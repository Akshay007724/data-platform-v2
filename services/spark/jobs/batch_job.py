"""
spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,\
             org.apache.hadoop:hadoop-aws:3.3.4,\
             org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  batch_job.py \
  --topic raw.sales --table local.raw.sales \
  --schema '{"id":"int64","name":"string","created_at":"timestamp"}'
"""
from __future__ import annotations
import argparse, json, logging, os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT",  "http://minio:9000")
MINIO_ACCESS   = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
KAFKA_BROKER   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


def build_spark() -> SparkSession:
    return (SparkSession.builder.appName("DataPlatform-Batch")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "s3a://warehouse/")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate())


def _ddl(arrow_schema: dict) -> str:
    tm = {"int32":"INT","int64":"BIGINT","float":"FLOAT","double":"DOUBLE",
          "boolean":"BOOLEAN","string":"STRING","timestamp":"TIMESTAMP","date":"DATE"}
    return ", ".join(f"`{c}` {tm.get(t,'STRING')}" for c, t in arrow_schema.items())


def run(topic: str, table: str, arrow_schema: dict,
        start: str = "earliest", end: str = "latest"):
    spark = build_spark()
    raw = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BROKER)
           .option("subscribe", topic)
           .option("startingOffsets", start)
           .option("endingOffsets", end)
           .option("failOnDataLoss", "false")
           .load())

    json_str = raw.selectExpr("CAST(value AS STRING) as v")
    parsed = (json_str
              .withColumn("p", F.from_json(F.col("v"), "data STRING, schema STRING"))
              .select(F.col("p.data").alias("data_str")))

    if parsed.isEmpty():
        logger.info("No records in %s — skipping", topic)
        spark.stop()
        return

    records = (spark.read
               .schema(spark.sql(f"SELECT {_ddl(arrow_schema)}").schema)
               .json(parsed.rdd.map(lambda r: r.data_str))
               .withColumn("_ingested_at", F.current_timestamp()))

    ns, tbl = table.split(".")[-2], table.split(".")[-1]
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS local.{ns}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            {_ddl(arrow_schema)},
            _ingested_at TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES ('write.format.default'='parquet',
                       'write.parquet.compression-codec'='snappy')
    """)
    records.writeTo(table).append()
    logger.info("Wrote %d rows to %s", records.count(), table)
    spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--topic",  required=True)
    p.add_argument("--table",  required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--start-offset", default="earliest")
    p.add_argument("--end-offset",   default="latest")
    args = p.parse_args()
    run(args.topic, args.table, json.loads(args.schema),
        args.start_offset, args.end_offset)
