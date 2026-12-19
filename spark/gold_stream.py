"""Minimal Gold: hourly aggregates per operator from validated Silver.

Sentiment and theme are explicit placeholders for the ML team; no model is
trained here. Reads Silver with skipChangeCommits=true so RGPD DELETEs on
Silver do not break the stream.
"""
from __future__ import annotations

import argparse
import os

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from common import build_spark, require_env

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


def aggregate(df: DataFrame) -> DataFrame:
    return (
        df.filter(F.col("is_synthetic") == F.lit(False))
        .withColumn("hour_bucket", F.date_trunc("hour", "published_at"))
        .groupBy("operator", "hour_bucket")
        .agg(
            F.count(F.lit(1)).alias("comment_count"),
            F.sum(F.col("is_synthetic").cast("int")).alias("synthetic_count"),
            F.sum((~F.col("is_synthetic")).cast("int")).alias("real_count"),
            F.countDistinct("video_id").alias("distinct_videos"),
            F.avg(F.length("content_clean")).alias("avg_content_length"),
            F.lit("unscored").alias("sentiment_label"),
            F.lit("unclassified").alias("theme_label"),
            F.current_timestamp().alias("gold_processed_ts"),
        )
    )


def process_batch(spark: SparkSession, batch_df: DataFrame, batch_id: int) -> None:
    agg = aggregate(batch_df)
    rows = agg.count()
    if rows == 0:
        return
    table = DeltaTable.forPath(spark, GOLD_PATH)
    (
        table.alias("t")
        .merge(agg.alias("s"), "t.operator = s.operator AND t.hour_bucket = s.hour_bucket")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"GOLD_BATCH batch={batch_id} groups={rows}")


def run(mode: str) -> None:
    spark = build_spark("gold-operator-hourly")
    spark.sparkContext.setLogLevel("WARN")
    ensure_table(spark)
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
