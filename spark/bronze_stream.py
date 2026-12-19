"""Bronze streaming job (Kappa): Kafka comments.raw -> Delta Bronze (append-only).

Reads both canonical generator JSON and Debezium CDC (unwrap + __* metadata)
from the same topic and preserves the raw payload plus Kafka metadata. Bronze
is a raw mirror of Kafka: no business filtering happens here.

Modes:
  replay  - availableNow trigger, starting at earliest; use for rebuilds
  live    - processingTime=10s trigger; use for the <1 minute latency demo

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/spark-apps/bronze_stream.py --mode replay
"""
from __future__ import annotations

import argparse
import os

from pyspark.sql import functions as F, types as T

from common import build_spark, require_env

cfg = require_env(("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC_RAW", "MINIO_BUCKET", "CHECKPOINT_ROOT"))
BOOTSTRAP = cfg["KAFKA_BOOTSTRAP_SERVERS"]
TOPIC = cfg["KAFKA_TOPIC_RAW"]
BUCKET = cfg["MINIO_BUCKET"]
CHECKPOINT_ROOT = cfg["CHECKPOINT_ROOT"]
BRONZE_PATH = os.getenv("BRONZE_TABLE_PATH", f"s3a://{BUCKET}/bronze/comments")
CHECKPOINT = os.getenv("BRONZE_CHECKPOINT", f"{CHECKPOINT_ROOT}/bronze_comments")

# Canonical payload schema (superset of generator + Debezium-unwrapped fields).
payload_schema = T.StructType([
    T.StructField("comment_id", T.StringType()),
    T.StructField("parent_id", T.StringType()),
    T.StructField("video_id", T.StringType()),
    T.StructField("operator", T.StringType()),
    T.StructField("author_hash", T.StringType()),
    T.StructField("content", T.StringType()),
    T.StructField("published_at", T.StringType()),
    T.StructField("collected_at", T.StringType()),
    T.StructField("script", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("is_synthetic", T.BooleanType()),
    T.StructField("batch_id", T.StringType()),
    T.StructField("__op", T.StringType()),
    T.StructField("__source_ts_ms", T.LongType()),
    T.StructField("__source_db", T.StringType()),
    T.StructField("__source_table", T.StringType()),
    T.StructField("__deleted", T.StringType()),
])


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Kafka comments.raw -> Delta Bronze")
    p.add_argument("--mode", choices=["live", "replay"], default="replay")
    p.add_argument(
        "--starting-offsets",
        choices=["earliest", "latest"],
        default=None,
        help="Default: earliest for replay, latest for live. Ignored when a checkpoint exists.",
    )
    return p.parse_args()


def run(mode: str, starting_offsets: str | None = None) -> None:
    starting = starting_offsets or ("earliest" if mode == "replay" else "latest")
    spark = build_spark("bronze-comments-stream")
    spark.sparkContext.setLogLevel("WARN")
    print(f"BRONZE_MODE mode={mode} starting_offsets={starting} failOnDataLoss=true")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", starting)
        .option("failOnDataLoss", "true")
        .load()
    )

    parsed = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingestion_ts"),
    )
    payload = F.from_json(F.col("raw_payload"), payload_schema).alias("p")

    bronze = (
        parsed.withColumn("p", payload)
        .select(
            F.col("p.comment_id").alias("comment_id"),
            F.col("p.parent_id").alias("parent_id"),
            F.col("p.video_id").alias("video_id"),
            F.col("p.operator").alias("operator"),
            F.col("p.author_hash").alias("author_hash"),
            F.col("p.content").alias("content"),
            F.col("p.published_at").alias("published_at"),
            F.col("p.collected_at").alias("collected_at"),
            F.col("p.script").alias("script"),
            F.col("p.source").alias("source"),
            F.col("p.is_synthetic").alias("is_synthetic"),
            F.col("p.batch_id").alias("batch_id"),
            F.col("p.__op").alias("cdc_op"),
            F.col("p.__source_ts_ms").alias("cdc_source_ts_ms"),
            F.col("p.__deleted").alias("cdc_deleted"),
            "kafka_key",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "ingestion_ts",
            "raw_payload",
        )
    )

    writer = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .option("mergeSchema", "true")
    )
    if mode == "live":
        writer = writer.trigger(processingTime="10 seconds")
    else:
        writer = writer.trigger(availableNow=True)
    query = writer.start(BRONZE_PATH)

    if mode == "replay":
        query.awaitTermination()
        count = spark.read.format("delta").load(BRONZE_PATH).count()
        print(f"BRONZE_DONE path={BRONZE_PATH} rows={count}")
    else:
        # Live mode runs until stopped; throughput is reported by spark/replay.py
        # over a finished batch, not here.
        query.awaitTermination()
    spark.stop()


def main() -> None:
    args = parse_args()
    run(args.mode, args.starting_offsets)


if __name__ == "__main__":
    main()
