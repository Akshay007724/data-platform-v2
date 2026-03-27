from __future__ import annotations
import argparse, json, logging, os
from pyspark.sql import functions as F
from batch_job import build_spark, _ddl

logger = logging.getLogger(__name__)
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
CHECKPOINT   = os.getenv("CHECKPOINT_PATH", "s3a://checkpoints/")


def run_streaming(topic: str, table: str, arrow_schema: dict, trigger_secs: int = 60):
    spark = build_spark()
    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BROKER)
              .option("subscribe", topic)
              .option("startingOffsets", "latest")
              .option("failOnDataLoss", "false")
              .load()
              .selectExpr("CAST(value AS STRING) as v")
              .withColumn("p", F.from_json(F.col("v"), "data STRING"))
              .select(F.col("p.data").alias("data_str")))

    def _write_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        records = (spark.read
                   .schema(spark.sql(f"SELECT {_ddl(arrow_schema)}").schema)
                   .json(batch_df.rdd.map(lambda r: r.data_str))
                   .withColumn("_ingested_at", F.current_timestamp()))
        ns = table.split(".")[-2]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS local.{ns}")
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table} (
                {_ddl(arrow_schema)}, _ingested_at TIMESTAMP
            ) USING iceberg
            PARTITIONED BY (days(_ingested_at))
        """)
        records.writeTo(table).append()
        logger.info("Batch %d: %d rows written", batch_id, records.count())

    (stream.writeStream.foreachBatch(_write_batch)
     .option("checkpointLocation", CHECKPOINT + topic)
     .trigger(processingTime=f"{trigger_secs} seconds")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--topic",  required=True)
    p.add_argument("--table",  required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--trigger-secs", type=int, default=60)
    args = p.parse_args()
    try:
        schema = json.loads(args.schema)
    except json.JSONDecodeError as e:
        raise SystemExit(f"Invalid --schema JSON: {e}")
    run_streaming(args.topic, args.table, schema, args.trigger_secs)
