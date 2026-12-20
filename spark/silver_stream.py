"""Silver streaming job: Bronze Delta -> validated/typed Delta Silver.

- Reads Bronze with skipChangeCommits=true so RGPD DELETEs on Bronze do not
  break the stream.
- Validates every micro-batch with Great Expectations (Pandas on the driver);
  failing rows go to silver_quarantine with reject_reason/reject_rule.
- Scrubs emails/phones, parses both Debezium (...Z) and generator (+00:00)
  timestamps, keeps the latest version per comment_id, and applies erasure.
"""
from __future__ import annotations

import argparse
import os
import sys
from typing import List

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

from common import build_spark, label_operator, require_env

sys.path.append("/opt/quality")
from silver_suite import validate_with_ge

cfg = require_env((
    "MINIO_BUCKET", "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC_RAW",
    "CHECKPOINT_ROOT", "ERASURE_PATH",
))
BUCKET = cfg["MINIO_BUCKET"]
BRONZE_PATH = os.getenv("BRONZE_TABLE_PATH", f"s3a://{BUCKET}/bronze/comments")
SILVER_PATH = os.getenv("SILVER_TABLE_PATH", f"s3a://{BUCKET}/silver/comments")
QUARANTINE_PATH = os.getenv("QUARANTINE_TABLE_PATH", f"s3a://{BUCKET}/silver_quarantine/comments")
CHECKPOINT = os.getenv("SILVER_CHECKPOINT", f"{cfg['CHECKPOINT_ROOT']}/silver_comments")
ERASURE_PATH = cfg["ERASURE_PATH"]

SILVER_SCHEMA = T.StructType([
    T.StructField("comment_id", T.StringType()),
    T.StructField("parent_id", T.StringType()),
    T.StructField("video_id", T.StringType()),
    T.StructField("operator", T.StringType()),
    T.StructField("author_hash", T.StringType()),
    T.StructField("content", T.StringType()),
    T.StructField("content_clean", T.StringType()),
    T.StructField("has_pii_removed", T.BooleanType()),
    T.StructField("published_at", T.TimestampType()),
    T.StructField("collected_at", T.TimestampType()),
    T.StructField("published_date", T.DateType()),
    T.StructField("published_hour", T.IntegerType()),
    T.StructField("script", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("is_synthetic", T.BooleanType()),
    T.StructField("batch_id", T.StringType()),
    T.StructField("cdc_op", T.StringType()),
    T.StructField("cdc_deleted", T.StringType()),
    T.StructField("kafka_topic", T.StringType()),
    T.StructField("kafka_partition", T.IntegerType()),
    T.StructField("kafka_offset", T.LongType()),
    T.StructField("kafka_timestamp", T.TimestampType()),
    T.StructField("ingestion_ts", T.TimestampType()),
    T.StructField("silver_processed_ts", T.TimestampType()),
    T.StructField("_row_id", T.LongType()),
])

QUARANTINE_SCHEMA = T.StructType([
    T.StructField("raw_payload", T.StringType()),
    T.StructField("kafka_topic", T.StringType()),
    T.StructField("kafka_partition", T.IntegerType()),
    T.StructField("kafka_offset", T.LongType()),
    T.StructField("kafka_timestamp", T.TimestampType()),
    T.StructField("ingestion_ts", T.TimestampType()),
    T.StructField("reject_reason", T.StringType()),
    T.StructField("reject_rule", T.StringType()),
    T.StructField("rejected_ts", T.TimestampType()),
    T.StructField("comment_id", T.StringType()),
    T.StructField("video_id", T.StringType()),
    T.StructField("_row_id", T.LongType()),
])

EMAIL_RE = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
PHONE_RE = r"(?:\+?212[-\s]?)?0[5-7](?:[-\s]?\d{2}){4}"


def ensure_table(spark: SparkSession, path: str, schema: T.StructType) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        (DeltaTable.createIfNotExists(spark).location(path).addColumns(schema).execute())


def parse_ts(col: F.Column) -> F.Column:
    """Parse Debezium '...Z' and generator '+00:00' ISO timestamps."""
    return F.coalesce(
        F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"),
        F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
        F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
        F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
        F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ssXXX"),
    )


def erased_hashes(spark: SparkSession) -> List[str]:
    if not DeltaTable.isDeltaTable(spark, ERASURE_PATH):
        return []
    rows = spark.read.format("delta").load(ERASURE_PATH).select("author_hash").distinct().collect()
    return [row[0] for row in rows if row[0]]


def process_batch(spark: SparkSession, batch_df: DataFrame, batch_id: int, mode: str) -> None:
    delete_mask = F.coalesce(
        (F.col("cdc_op") == F.lit("d")) | (F.col("cdc_deleted") == F.lit("true")),
        F.lit(False),
    )
    deletes = [r[0] for r in batch_df.filter(delete_mask).select("comment_id").distinct().collect() if r[0]]
    if deletes and DeltaTable.isDeltaTable(spark, SILVER_PATH):
        DeltaTable.forPath(spark, SILVER_PATH).delete(F.col("comment_id").isin(deletes))

    work = (
        batch_df.filter(~delete_mask)
        .filter(F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False))
        .withColumn("_row_id", F.monotonically_increasing_id())
        .withColumn("published_at_ts", parse_ts(F.col("published_at")))
        .withColumn("collected_at_ts", parse_ts(F.col("collected_at")))
    )
    window = Window.partitionBy("comment_id").orderBy(
        F.col("kafka_timestamp").desc(), F.col("kafka_offset").desc(), F.col("_row_id").desc()
    )
    work = work.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")
    # Before validation, so a missing operator is a visible bucket, not a null
    # that Gold cannot merge and Great Expectations may reject.
    work = label_operator(work)

    pdf = work.toPandas().set_index("_row_id")
    valid_pdf, invalid_pdf, _ = validate_with_ge(pdf)

    invalid_ids = [int(i) for i in invalid_pdf.index]
    if invalid_ids:
        invalid_rows = work.filter(F.col("_row_id").isin(invalid_ids))
        rule_pdf = invalid_pdf[["reject_reason", "reject_rule"]].reset_index()
        rule_df = spark.createDataFrame(rule_pdf)
        invalid_rows = invalid_rows.join(F.broadcast(rule_df), on="_row_id", how="inner")
        invalid_rows = invalid_rows.select(
            "raw_payload", "kafka_topic", "kafka_partition", "kafka_offset",
            "kafka_timestamp", "ingestion_ts", "reject_reason", "reject_rule",
            F.current_timestamp().alias("rejected_ts"), "comment_id", "video_id", "_row_id",
        )
        (invalid_rows.write.format("delta").mode("append")
         .option("mergeSchema", "true").save(QUARANTINE_PATH))
        valid = work.filter(~F.col("_row_id").isin(invalid_ids))
    else:
        valid = work

    valid = (
        valid.withColumn(
            "content_clean",
            F.regexp_replace(F.regexp_replace(F.col("content"), EMAIL_RE, "[PII]"), PHONE_RE, "[PII]"),
        )
        .withColumn("has_pii_removed", F.col("content_clean") != F.col("content"))
        .withColumn("published_date", F.to_date("published_at_ts"))
        .withColumn("published_hour", F.hour("published_at_ts"))
    )

    erased = erased_hashes(spark)
    if erased:
        valid = valid.filter(~F.col("author_hash").isin(erased))

    final = valid.select(
        "comment_id", "parent_id", "video_id", "operator", "author_hash", "content",
        "content_clean", "has_pii_removed",
        F.col("published_at_ts").alias("published_at"),
        F.col("collected_at_ts").alias("collected_at"),
        "published_date", "published_hour", "script", "source", "is_synthetic",
        "batch_id", "cdc_op", "cdc_deleted", "kafka_topic", "kafka_partition",
        "kafka_offset", "kafka_timestamp", "ingestion_ts", "_row_id",
    ).withColumn("silver_processed_ts", F.current_timestamp())

    rows = final.count()
    if rows == 0:
        print(f"SILVER_BATCH batch={batch_id} rows=0 (no valid rows)")
        return

    table = DeltaTable.forPath(spark, SILVER_PATH)
    (
        table.alias("t")
        .merge(final.alias("s"), "t.comment_id = s.comment_id")
        .whenMatchedUpdateAll(
            condition="s.kafka_timestamp > t.kafka_timestamp OR "
                      "(s.kafka_timestamp = t.kafka_timestamp AND s.kafka_offset > t.kafka_offset)"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    # Anti-join only blocks new writes; DELETE removes rows written before the request.
    if erased:
        table.delete(F.col("author_hash").isin(erased))

    if mode == "live":
        stats = final.agg(
            F.percentile_approx(
                F.unix_timestamp("silver_processed_ts") - F.unix_timestamp("kafka_timestamp"),
                [0.5, 0.95],
            ).alias("p")
        ).collect()[0][0]
        print(f"SILVER_LATENCY batch={batch_id} rows={rows} p50={stats[0]}s p95={stats[1]}s erasures={len(erased)}")
    else:
        print(f"SILVER_BATCH batch={batch_id} rows={rows} mode=replay erasures={len(erased)}")


def run(mode: str) -> None:
    spark = build_spark("silver-comments-stream")
    spark.sparkContext.setLogLevel("WARN")
    ensure_table(spark, SILVER_PATH, SILVER_SCHEMA)
    ensure_table(spark, QUARANTINE_PATH, QUARANTINE_SCHEMA)
    print(f"SILVER_MODE mode={mode} bronze={BRONZE_PATH} skipChangeCommits=true")

    bronze = (
        spark.readStream.format("delta")
        .option("skipChangeCommits", "true")
        .load(BRONZE_PATH)
    )
    writer = (
        bronze.writeStream.outputMode("append")
        .foreachBatch(lambda df, bid: process_batch(spark, df, bid, mode))
        .option("checkpointLocation", CHECKPOINT)
        .option("mergeSchema", "true")
    )
    if mode == "live":
        writer = writer.trigger(processingTime="10 seconds")
    else:
        writer = writer.trigger(availableNow=True)
    query = writer.start()
    query.awaitTermination()
    if mode == "replay":
        print(f"SILVER_DONE rows={spark.read.format('delta').load(SILVER_PATH).count()} "
              f"quarantine={spark.read.format('delta').load(QUARANTINE_PATH).count()}")
    spark.stop()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bronze -> Silver Delta stream")
    p.add_argument("--mode", choices=["live", "replay"], default="replay")
    return p.parse_args()


if __name__ == "__main__":
    run(parse_args().mode)
