"""Gold: hourly aggregates per operator, recomputed from Silver.

Each micro-batch only identifies the (operator, hour_bucket) keys it touches.
Those buckets are re-aggregated from the Silver table and the Gold row is
replaced. A micro-batch sum would be wrong: foreachBatch can retry, and a sum
cannot rebuild distinct_videos or avg_content_length.

A missing operator is stored as `unlabeled`. Null is not a usable merge key,
so those comments used to vanish from Gold.

Silver is read with skipChangeCommits=true, so a DELETE on Silver does not
open a Gold batch. erasure_admin collects the affected keys before deleting
and calls rebuild_buckets itself. A later streaming batch is not required.
"""
from __future__ import annotations

import argparse
import os

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from common import UNLABELED_OPERATOR, build_spark, label_operator, require_env

cfg = require_env(("MINIO_BUCKET", "CHECKPOINT_ROOT"))
BUCKET = cfg["MINIO_BUCKET"]
SILVER_PATH = os.getenv("SILVER_TABLE_PATH", f"s3a://{BUCKET}/silver/comments")
GOLD_PATH = os.getenv("GOLD_TABLE_PATH", f"s3a://{BUCKET}/gold/operator_hourly")
CHECKPOINT = os.getenv("GOLD_CHECKPOINT", f"{cfg['CHECKPOINT_ROOT']}/gold_operator_hourly")

GOLD_SCHEMA = T.StructType([
    T.StructField("operator", T.StringType()),
    T.StructField("hour_bucket", T.TimestampType()),
    T.StructField("comment_count", T.LongType()),
    T.StructField("synthetic_count", T.LongType()),
    T.StructField("real_count", T.LongType()),
    T.StructField("distinct_videos", T.LongType()),
    T.StructField("avg_content_length", T.DoubleType()),
    T.StructField("sentiment_label", T.StringType()),
    T.StructField("theme_label", T.StringType()),
    T.StructField("gold_processed_ts", T.TimestampType()),
])


def ensure_table(spark: SparkSession) -> None:
    if not DeltaTable.isDeltaTable(spark, GOLD_PATH):
        (DeltaTable.createIfNotExists(spark).location(GOLD_PATH)
         .addColumns(GOLD_SCHEMA).execute())


def real_comments(df: DataFrame) -> DataFrame:
    """Rows that belong in Gold. Synthetic comments never reach this table."""
    return label_operator(df).filter(F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False))


def aggregate(df: DataFrame) -> DataFrame:
    # synthetic_count stays in the Delta schema so existing tables still merge.
    # Silver already excludes synthetic rows, so the value is always 0.
    return (
        real_comments(df)
        .withColumn("hour_bucket", F.date_trunc("hour", "published_at"))
        .groupBy("operator", "hour_bucket")
        .agg(
            F.count(F.lit(1)).alias("comment_count"),
            F.lit(0).cast("long").alias("synthetic_count"),
            F.count(F.lit(1)).alias("real_count"),
            F.countDistinct("video_id").alias("distinct_videos"),
            F.avg(F.length("content_clean")).alias("avg_content_length"),
            F.lit("unscored").alias("sentiment_label"),
            F.lit("unclassified").alias("theme_label"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
    )


def touched_keys(batch_df: DataFrame) -> DataFrame:
    """Buckets this micro-batch can change. Same real-comment filter as aggregate."""
    return (
        real_comments(batch_df)
        .withColumn("hour_bucket", F.date_trunc("hour", "published_at"))
        .where(F.col("hour_bucket").isNotNull())
        .select("operator", "hour_bucket")
        .distinct()
    )


def rebuild_buckets(spark: SparkSession, keys: DataFrame) -> tuple[int, int]:
    """Replace Gold rows for these (operator, hour_bucket) keys from current Silver.

    A key with no remaining Silver rows is deleted, so a retry and an erasure
    both converge on the same totals. Returns (groups_written, keys).
    """
    keys = (
        keys.select("operator", "hour_bucket")
        .where(F.col("operator").isNotNull() & F.col("hour_bucket").isNotNull())
        .distinct()
        .cache()
    )
    try:
        n_keys = keys.count()
        if n_keys == 0:
            return 0, 0
        ensure_table(spark)
        if not DeltaTable.isDeltaTable(spark, SILVER_PATH):
            return 0, n_keys

        silver = (
            real_comments(spark.read.format("delta").load(SILVER_PATH))
            .withColumn("hour_bucket", F.date_trunc("hour", "published_at"))
        )
        affected = (
            silver.join(F.broadcast(keys), ["operator", "hour_bucket"], "left_semi")
            .drop("hour_bucket")
        )
        agg = aggregate(affected).cache()
        try:
            n_groups = agg.count()
            table = DeltaTable.forPath(spark, GOLD_PATH)
            if n_groups:
                (
                    table.alias("t")
                    .merge(agg.alias("s"), "t.operator = s.operator AND t.hour_bucket = s.hour_bucket")
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
                )
            if n_groups < n_keys:
                stale = keys.join(
                    agg.select("operator", "hour_bucket"),
                    ["operator", "hour_bucket"],
                    "left_anti",
                )
                (
                    table.alias("t")
                    .merge(stale.alias("s"), "t.operator = s.operator AND t.hour_bucket = s.hour_bucket")
                    .whenMatchedDelete()
                    .execute()
                )
            return n_groups, n_keys
        finally:
            agg.unpersist()
    finally:
        keys.unpersist()


def process_batch(spark: SparkSession, batch_df: DataFrame, batch_id: int) -> None:
    keys = touched_keys(batch_df)
    if not DeltaTable.isDeltaTable(spark, SILVER_PATH):
        n_keys = keys.count()
        if n_keys == 0:
            print(f"GOLD_BATCH batch={batch_id} groups=0 keys=0")
        else:
            print(f"GOLD_BATCH batch={batch_id} groups=0 keys={n_keys} silver_absent=true")
        return
    n_groups, n_keys = rebuild_buckets(spark, keys)
    print(f"GOLD_BATCH batch={batch_id} groups={n_groups} keys={n_keys}")


def repair_unlabeled(spark: SparkSession) -> None:
    """Fold already-written null operator rows into the unlabeled bucket.

    Streaming checkpoints do not reread old Silver comments, so a code change
    alone would leave the previous null Gold group in place.
    """
    groups, n_keys = 0, 0
    if DeltaTable.isDeltaTable(spark, SILVER_PATH):
        silver = spark.read.format("delta").load(SILVER_PATH)
        raw = F.trim(F.col("operator"))
        keys = (
            silver.filter(F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False))
            .filter(raw.isNull() | (raw == F.lit("")))
            .withColumn("operator", F.lit(UNLABELED_OPERATOR))
            .withColumn("hour_bucket", F.date_trunc("hour", "published_at"))
            .where(F.col("hour_bucket").isNotNull())
            .select("operator", "hour_bucket")
        )
        groups, n_keys = rebuild_buckets(spark, keys)
    dropped = False
    if DeltaTable.isDeltaTable(spark, GOLD_PATH):
        stale = (
            spark.read.format("delta").load(GOLD_PATH)
            .filter(F.col("operator").isNull() | (F.trim(F.col("operator")) == F.lit("")))
        )
        if stale.limit(1).count():
            DeltaTable.forPath(spark, GOLD_PATH).delete(
                F.col("operator").isNull() | (F.trim(F.col("operator")) == F.lit(""))
            )
            dropped = True
    print(f"GOLD_UNLABELED keys={n_keys} groups={groups} dropped_null_rows={str(dropped).lower()}")


def run(mode: str) -> None:
    spark = build_spark("gold-operator-hourly")
    spark.sparkContext.setLogLevel("WARN")
    ensure_table(spark)
    repair_unlabeled(spark)
    print(f"GOLD_MODE mode={mode} silver={SILVER_PATH} skipChangeCommits=true")
    silver = (spark.readStream.format("delta")
              .option("skipChangeCommits", "true")
              .load(SILVER_PATH))
    writer = (silver.writeStream.outputMode("append")
              .foreachBatch(lambda df, bid: process_batch(spark, df, bid))
              .option("checkpointLocation", CHECKPOINT))
    if mode == "live":
        writer = writer.trigger(processingTime="10 seconds")
    else:
        writer = writer.trigger(availableNow=True)
    writer.start().awaitTermination()
    if mode == "replay":
        print(f"GOLD_DONE rows={spark.read.format('delta').load(GOLD_PATH).count()}")
    spark.stop()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Silver -> Gold hourly aggregates")
    p.add_argument("--mode", choices=["live", "replay"], default="replay")
    return p.parse_args()


if __name__ == "__main__":
    run(parse_args().mode)
