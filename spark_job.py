"""Spark Structured Streaming: Kafka -> Iceberg (bronze + silver).

Bronze: raw events as they arrive, partitioned by event date.
Silver: deduped on transaction_id, SUCCESS only, enriched with a
spend band — the table analytics queries run against.

Run inside the spark container (see README for the full spark-submit):
    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.hadoop:hadoop-aws:3.3.4 \
      --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
      --conf spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog \
      --conf spark.sql.catalog.local.type=hadoop \
      --conf spark.sql.catalog.local.warehouse=s3a://warehouse \
      /opt/spark-job/spark_job.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, when
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "upi-transactions"

SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("event_time", StringType()),
    StructField("payer_upi", StringType()),
    StructField("payee_name", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("status", StringType()),
    StructField("payment_mode", StringType()),
])


def main():
    spark = (
        SparkSession.builder.appName("upi-streaming-lakehouse")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.streaming.checkpointLocation", "s3a://warehouse/checkpoints")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # create the warehouse bucket + tables if missing
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.analytics")
    spark.sql(
        "CREATE TABLE IF NOT EXISTS local.analytics.bronze_transactions ("
        "  transaction_id STRING, event_time TIMESTAMP, payer_upi STRING,"
        "  payee_name STRING, category STRING, amount DOUBLE, currency STRING,"
        "  status STRING, payment_mode STRING"
        ") USING iceberg PARTITIONED BY (days(event_time))"
    )
    spark.sql(
        "CREATE TABLE IF NOT EXISTS local.analytics.silver_transactions ("
        "  transaction_id STRING, event_time TIMESTAMP, payer_upi STRING,"
        "  payee_name STRING, category STRING, amount DOUBLE, currency STRING,"
        "  status STRING, payment_mode STRING, spend_band STRING"
        ") USING iceberg PARTITIONED BY (days(event_time))"
    )

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .select(from_json(col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", to_timestamp("event_time"))
        # late data up to 10 minutes is accepted; older is dropped
        .withWatermark("event_time", "10 minutes")
    )

    # bronze: everything, exactly as it arrived
    bronze = raw.writeStream.format("iceberg").outputMode("append") \
        .option("checkpointLocation", "s3a://warehouse/checkpoints/bronze") \
        .toTable("local.analytics.bronze_transactions")

    # silver: dedupe on transaction_id, SUCCESS only, spend band enrichment
    silver = (
        raw.dropDuplicates(["transaction_id"])
        .filter(col("status") == "SUCCESS")
        .withColumn("spend_band", when(col("amount") < 500, "small")
                    .when(col("amount") < 5000, "medium").otherwise("large"))
    )
    silver_q = silver.writeStream.format("iceberg").outputMode("append") \
        .option("checkpointLocation", "s3a://warehouse/checkpoints/silver") \
        .toTable("local.analytics.silver_transactions")

    bronze.awaitTermination()
    silver_q.awaitTermination()


if __name__ == "__main__":
    main()
