# Fintech Streaming Lakehouse

A real-time streaming ETL pipeline that mirrors production data engineering:
**Kafka → Spark Structured Streaming → Apache Iceberg (on S3-compatible storage) → Athena-style SQL.**

Built to prove, in interviews, the exact stack Lucifer uses daily at Anand Rathi IT:
PySpark, Kafka, Spark Streaming, Iceberg, S3, SQL — with honest, runnable code on
synthetic data (no company data, ever).

## Architecture

```
synthetic UPI transactions (producer.py)
        │  Kafka topic: upi-transactions
        ▼
Spark Structured Streaming (spark_job.py)
  ├─ watermark + dedupe on transaction_id
  ├─ bronze: raw events → Iceberg table
  └─ silver: cleaned, enriched → Iceberg table
        │  MinIO (S3-compatible, local) as the lake
        ▼
SQL analytics on Iceberg (Athena / Spark SQL / Trino)
```

## Run it (Docker, ~10 min)

Prerequisite: Docker Desktop on your Mac.

```bash
docker compose up -d          # Kafka + Spark (master + worker) + MinIO
docker compose ps             # wait until kafka and minio show healthy
```

Create the lake bucket once, in the MinIO console at http://localhost:9001
(log in as minioadmin / minioadmin): **Buckets → Create Bucket → `warehouse`**.
The Spark job writes its Iceberg tables to `s3a://warehouse`, so the bucket
has to exist before the first run.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python producer.py            # streams synthetic transactions into Kafka
docker compose exec spark spark-submit \
  --master spark://spark:7077 \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.local.type=hadoop \
  --conf spark.sql.catalog.local.warehouse=s3a://warehouse \
  /opt/spark-job/spark_job.py
```

Then query the silver table from the Spark SQL shell or the MinIO console
(http://localhost:9001, minioadmin / minioadmin).

## What this proves in an interview

- **Streaming:** watermarking, late data, exactly-once via idempotent writes + dedupe.
- **Iceberg:** schema evolution, partitioning by event date, time travel, compaction.
- **Spark internals:** shuffle vs broadcast joins, skew handling (salting the
  hot merchant key), checkpointing and state.
- **Cost thinking:** why Iceberg + S3 beats a warehouse for raw events, and
  where you would still use Snowflake/Redshift (the silver/gold serving layer).

## Interview answers this project gives you

- "Walk me through a pipeline you built end to end." → this one, 2 minutes.
- "How do you handle late-arriving data?" → watermark + dedupe, show the code.
- "Why Iceberg over plain Parquet?" → time travel, schema evolution, ACID on the lake.
- "How would you scale this to 500 GB/day?" → partition pruning, compaction,
  broadcast joins, and what breaks first (state size, small files).

## Layout

- `producer.py` — synthetic UPI transaction generator → Kafka
- `spark_job.py` — Structured Streaming job: bronze + silver Iceberg tables
- `docker-compose.yml` — Kafka (KRaft), Spark master + worker, MinIO
- `requirements.txt` — producer dependencies
- `analytics.sql` — example analytics queries on the silver table
