from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, sum, avg,
    when, round as spark_round
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, BooleanType, IntegerType, TimestampType
)

# ── SCHEMA des messages Kafka ────────────────────────────────────────────────
TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("customer_country", StringType(), True),
    StructField("merchant_country", StringType(), True),
    StructField("is_fraud", BooleanType(), True),
    StructField("hour", IntegerType(), True),
    StructField("day_of_week", IntegerType(), True),
])

def create_spark_session():
    """Crée une session Spark avec les connecteurs Kafka et PostgreSQL."""
    return (SparkSession.builder
        .appName("FinancialTransactionsPipeline")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.postgresql:postgresql:42.6.0")
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint")
        .getOrCreate())

def write_to_postgres(df, table_name, mode="append"):
    """Écrit un DataFrame dans PostgreSQL."""
    (df.write
        .format("jdbc")
        .option("url", "jdbc:postgresql://postgres:5432/transactions_db")
        .option("dbtable", table_name)
        .option("user", "pipeline")
        .option("password", "pipeline123")
        .option("driver", "org.postgresql.Driver")
        .mode(mode)
        .save())

def process_batch(batch_df, batch_id):
    """Traite chaque micro-batch de transactions."""
    if batch_df.isEmpty():
        return

    total = batch_df.count()
    print(f"\n=== Batch {batch_id} — {total} transactions ===")

    # ── Détection fraudes en temps réel ─────────────────────────────────
    frauds = batch_df.filter(col("is_fraud") == True)
    fraud_count = frauds.count()

    if fraud_count > 0:
        print(f"\n🚨 ALERTE FRAUDE — {fraud_count} transaction(s) suspecte(s) !")
        print("─" * 60)
        frauds.select(
            "transaction_id", "amount", "currency",
            "transaction_type", "merchant",
            "customer_country", "merchant_country", "hour"
        ).show(truncate=False)
        print("─" * 60)
    else:
        print("✅ Aucune fraude détectée dans ce batch")

    # ── Sauvegarder les transactions brutes ──────────────────────────────
    write_to_postgres(batch_df, "transactions_raw")

    # ── Agrégations globales ─────────────────────────────────────────────
    agg_df = batch_df.agg(
        count("*").alias("total_transactions"),
        spark_round(sum("amount"), 2).alias("total_amount"),
        count(when(col("is_fraud") == True, 1)).alias("fraud_count"),
        spark_round(avg("amount"), 2).alias("avg_amount")
    )

    agg_df = agg_df.withColumn(
        "fraud_rate",
        spark_round(col("fraud_count") / col("total_transactions"), 4)
    )

    from pyspark.sql.functions import current_timestamp, expr
    agg_df = (agg_df
        .withColumn("window_start", current_timestamp())
        .withColumn("window_end", expr("window_start + interval 30 seconds")))

    write_to_postgres(agg_df, "transactions_aggregated")

    # ── Agrégations par type ─────────────────────────────────────────────
    type_df = (batch_df
        .groupBy("transaction_type")
        .agg(
            count("*").alias("count"),
            spark_round(sum("amount"), 2).alias("total_amount")
        )
        .withColumn("window_start", current_timestamp()))

    write_to_postgres(type_df, "transactions_by_type")

    # ── Résumé console ───────────────────────────────────────────────────
    print(f"Total : {total} | Fraudes : {fraud_count} | Taux : {fraud_count/total*100:.1f}% | Inséré dans PostgreSQL ✓")

def run_pipeline():
    """Lance le pipeline Spark Streaming."""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("Pipeline Spark démarré — lecture de Kafka...")

    # Lire le flux Kafka
    raw_stream = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .load())

    # Désérialiser les messages JSON
    transactions = (raw_stream
        .select(
            from_json(
                col("value").cast("string"),
                TRANSACTION_SCHEMA
            ).alias("data")
        )
        .select("data.*")
        .withColumn("timestamp",
                    col("timestamp").cast(TimestampType())))

    # Lancer le streaming avec micro-batches de 30 secondes
    query = (transactions.writeStream
        .foreachBatch(process_batch)
        .trigger(processingTime="30 seconds")
        .option("checkpointLocation", "/tmp/checkpoint")
        .start())

    print("Pipeline en cours — Ctrl+C pour arrêter")
    query.awaitTermination()

if __name__ == "__main__":
    run_pipeline()