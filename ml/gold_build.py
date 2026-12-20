"""Batch rebuild of Gold analytics tables from Silver + ML predictions (Task 8).

Builds three Delta tables under s3a://<bucket>/gold:

- operator_hourly: same schema as spark/gold_stream.py (which is left
  untouched). Rebuilt from real scored comments (is_synthetic=false inner
  joined with silver_scored.comments) and replaces the streaming placeholders
  (unscored/unclassified) with the majority predicted sentiment/theme per
  operator-hour (ties broken alphabetically).
- cube_trends: cube(operator, theme, sentiment, hour) over real scored
  comments with comment_count; NULL subtotal cells are coalesced to 'ALL'.
  `hour` is the UTC hour formatted as 'yyyy-MM-dd HH:00:00' (or 'ALL').
- spikes: rolling z-score of hourly negative (sentiment_pred='negatif') volume
  per operator on a zero-filled hourly grid. Baseline = previous
  --window-hours hours (excluding the current hour), sample stddev. An
  operator-hour is scored only when it has at least --min-baseline baseline
  hours and baseline_std > 0; rows with z >= --z-threshold are written.

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/ml/gold_build.py
"""
from __future__ import annotations

import argparse
import os
from typing import List

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

from common import build_spark, require_env

HOURLY_SCHEMA = T.StructType([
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
HOURLY_COLUMNS = [f.name for f in HOURLY_SCHEMA.fields]

CUBE_SCHEMA = T.StructType([
    T.StructField("operator", T.StringType()),
    T.StructField("theme", T.StringType()),
    T.StructField("sentiment", T.StringType()),
    T.StructField("hour", T.StringType()),
    T.StructField("comment_count", T.LongType()),
])
CUBE_COLUMNS = [f.name for f in CUBE_SCHEMA.fields]

SPIKES_SCHEMA = T.StructType([
    T.StructField("operator", T.StringType()),
    T.StructField("hour_bucket", T.TimestampType()),
    T.StructField("negative_count", T.LongType()),
    T.StructField("baseline_hours", T.LongType()),
    T.StructField("baseline_mean", T.DoubleType()),
    T.StructField("baseline_std", T.DoubleType()),
    T.StructField("z_score", T.DoubleType()),
    T.StructField("gold_processed_ts", T.TimestampType()),
])
SPIKES_COLUMNS = [f.name for f in SPIKES_SCHEMA.fields]

DEFAULT_WINDOW_HOURS = 24
DEFAULT_MIN_BASELINE = 5
DEFAULT_Z_THRESHOLD = 3.0


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Rebuild Gold operator_hourly/cube_trends/spikes")
    p.add_argument("--silver-path", default=None)
    p.add_argument("--scored-path", default=None)
    p.add_argument("--gold-root", default=None)
    p.add_argument("--window-hours", type=int, default=DEFAULT_WINDOW_HOURS)
    p.add_argument("--min-baseline", type=int, default=DEFAULT_MIN_BASELINE)
    p.add_argument("--z-threshold", type=float, default=DEFAULT_Z_THRESHOLD)
    args = p.parse_args()
    if args.window_hours < 1:
        p.error("--window-hours must be >= 1")
    if args.min_baseline < 1:
        p.error("--min-baseline must be >= 1")
    if args.z_threshold <= 0:
        p.error("--z-threshold must be > 0")
    return args


def majority_label(
    df: DataFrame, pred_col: str, out_col: str
) -> DataFrame:
    """Most frequent predicted label per (operator, hour_bucket), ties alphabetical."""
    counts = df.groupBy("operator", "hour_bucket", pred_col).agg(
        F.count(F.lit(1)).alias("_label_count")
    )
    w = Window.partitionBy("operator", "hour_bucket").orderBy(
        F.desc("_label_count"), F.asc(pred_col)
    )
    return (
        counts.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select("operator", "hour_bucket", F.col(pred_col).alias(out_col))
    )


def write_delta(df: DataFrame, path: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )


def existing_rows(spark: SparkSession, path: str) -> str:
    if not DeltaTable.isDeltaTable(spark, path):
        return "absent"
    return str(spark.read.format("delta").load(path).count())


def build_operator_hourly(spark: SparkSession, base: DataFrame, matched: int, path: str) -> None:
    base_hour = base.withColumn("hour_bucket", F.date_trunc("hour", F.col("published_at")))
    hourly = base_hour.groupBy("operator", "hour_bucket").agg(
        F.count(F.lit(1)).cast("long").alias("comment_count"),
        F.lit(0).cast("long").alias("synthetic_count"),
        F.count(F.lit(1)).cast("long").alias("real_count"),
        F.countDistinct("video_id").cast("long").alias("distinct_videos"),
        F.avg(F.length(F.col("content_clean"))).cast("double").alias("avg_content_length"),
    )
    sent_mode = majority_label(base_hour, "sentiment_pred", "sentiment_label")
    theme_mode = majority_label(base_hour, "theme_pred", "theme_label")
    out = (
        hourly.join(sent_mode, ["operator", "hour_bucket"], "left")
        .join(theme_mode, ["operator", "hour_bucket"], "left")
        .withColumn("gold_processed_ts", F.current_timestamp())
        .select(*HOURLY_COLUMNS)
    )
    write_delta(out, path)

    check = spark.read.format("delta").load(path)
    stats = check.agg(
        F.count("*").alias("rows"),
        F.sum("comment_count").alias("comments"),
        F.sum("real_count").alias("real_comments"),
        F.sum("synthetic_count").alias("synthetic_comments"),
        F.sum(F.when(F.length("sentiment_label") == 0, 1).otherwise(0)).alias("empty_sent_labels"),
        F.sum(F.when(F.col("sentiment_label").isNull() | F.col("theme_label").isNull(), 1).otherwise(0)).alias("null_labels"),
        F.sum(
            F.when(
                F.col("sentiment_label").isin("unscored", "")
                | F.col("theme_label").isin("unclassified", ""),
                1,
            ).otherwise(0)
        ).alias("placeholder_rows"),
    ).collect()[0]
    assert stats["rows"] == check.count()
    assert stats["comments"] == matched, (stats["comments"], matched)
    assert stats["real_comments"] == matched, (stats["real_comments"], matched)
    assert stats["synthetic_comments"] == 0
    assert stats["null_labels"] == 0 and stats["empty_sent_labels"] == 0
    assert stats["placeholder_rows"] == 0, stats["placeholder_rows"]
    print(
        f"HOURLY_OK rows={stats['rows']} comments={stats['comments']} "
        f"null_labels=0 placeholder_rows=0 placeholders_replaced=unscored/unclassified"
    )
    for col_name in ("sentiment_label", "theme_label"):
        dist = (
            check.groupBy(col_name).count().orderBy(col_name).collect()
        )
        detail = " ".join(f"{r[0]}={r[1]}" for r in dist)
        print(f"HOURLY_DIST {col_name} {detail}")


def build_cube(spark: SparkSession, base: DataFrame, matched: int, path: str) -> None:
    dims = base.select(
        F.col("operator"),
        F.col("theme_pred").alias("theme"),
        F.col("sentiment_pred").alias("sentiment"),
        F.date_format(
            F.date_trunc("hour", F.col("published_at")), "yyyy-MM-dd HH:00:00"
        ).alias("hour"),
    )
    cubed = (
        dims.cube("operator", "theme", "sentiment", "hour")
        .agg(F.count(F.lit(1)).cast("long").alias("comment_count"))
        .select(
            F.coalesce(F.col("operator"), F.lit("ALL")).alias("operator"),
            F.coalesce(F.col("theme"), F.lit("ALL")).alias("theme"),
            F.coalesce(F.col("sentiment"), F.lit("ALL")).alias("sentiment"),
            F.coalesce(F.col("hour"), F.lit("ALL")).alias("hour"),
            F.col("comment_count"),
        )
        .select(*CUBE_COLUMNS)
    )
    write_delta(cubed, path)

    check = spark.read.format("delta").load(path)
    stats = check.agg(
        F.count("*").alias("rows"),
        F.sum(
            F.when(
                F.col("operator").isNull()
                | F.col("theme").isNull()
                | F.col("sentiment").isNull()
                | F.col("hour").isNull(),
                1,
            ).otherwise(0)
        ).alias("null_cells"),
        F.sum(
            F.when(
                (F.col("operator") == "ALL")
                & (F.col("theme") == "ALL")
                & (F.col("sentiment") == "ALL")
                & (F.col("hour") == "ALL"),
                1,
            ).otherwise(0)
        ).alias("grand_rows"),
        F.sum(
            F.when(
                (F.col("operator") == "ALL")
                & (F.col("theme") == "ALL")
                & (F.col("sentiment") == "ALL")
                & (F.col("hour") == "ALL"),
                F.col("comment_count"),
            ).otherwise(F.lit(0))
        ).alias("grand_total"),
        F.sum(
            F.when(
                (F.col("operator") != "ALL")
                & (F.col("theme") != "ALL")
                & (F.col("sentiment") != "ALL")
                & (F.col("hour") != "ALL"),
                F.col("comment_count"),
            ).otherwise(F.lit(0))
        ).alias("detailed_total"),
        F.sum(
            F.when(
                (F.col("operator") != "ALL")
                & (F.col("theme") == "ALL")
                & (F.col("sentiment") == "ALL")
                & (F.col("hour") == "ALL"),
                F.col("comment_count"),
            ).otherwise(F.lit(0))
        ).alias("operator_total"),
        F.sum(
            F.when(
                (F.col("operator") == "ALL")
                & (F.col("theme") != "ALL")
                & (F.col("sentiment") == "ALL")
                & (F.col("hour") == "ALL"),
                F.col("comment_count"),
            ).otherwise(F.lit(0))
        ).alias("theme_total"),
        F.sum(
            F.when(
                (F.col("operator") == "ALL")
                & (F.col("theme") == "ALL")
                & (F.col("sentiment") != "ALL")
                & (F.col("hour") == "ALL"),
                F.col("comment_count"),
            ).otherwise(F.lit(0))
        ).alias("sentiment_total"),
        F.sum(
            F.when(
                (F.col("operator") == "ALL")
                & (F.col("theme") == "ALL")
                & (F.col("sentiment") == "ALL")
                & (F.col("hour") != "ALL"),
                F.col("comment_count"),
            ).otherwise(F.lit(0))
        ).alias("hour_total"),
        F.sum(
            F.when(
                (F.col("operator") == "ALL")
                | (F.col("theme") == "ALL")
                | (F.col("sentiment") == "ALL")
                | (F.col("hour") == "ALL"),
                1,
            ).otherwise(0)
        ).alias("subtotal_rows"),
    ).collect()[0]
    assert stats["null_cells"] == 0, stats["null_cells"]
    assert stats["grand_rows"] == 1, stats["grand_rows"]
    assert stats["grand_total"] == matched, (stats["grand_total"], matched)
    assert stats["detailed_total"] == matched, (stats["detailed_total"], matched)
    assert stats["operator_total"] == matched, (stats["operator_total"], matched)
    assert stats["theme_total"] == matched, (stats["theme_total"], matched)
    assert stats["sentiment_total"] == matched, (stats["sentiment_total"], matched)
    assert stats["hour_total"] == matched, (stats["hour_total"], matched)
    print(
        f"CUBE_OK rows={stats['rows']} comments={stats['detailed_total']} "
        f"detailed_rows={stats['rows'] - stats['subtotal_rows']} "
        f"subtotal_rows={stats['subtotal_rows']} grand_total={stats['grand_total']} "
        f"null_cells=0 dims=operator,theme,sentiment,hour subtotal='ALL'"
    )


def build_spikes(
    spark: SparkSession,
    base: DataFrame,
    path: str,
    window_hours: int,
    min_baseline: int,
    z_threshold: float,
) -> None:
    base_hour = base.withColumn("hour_bucket", F.date_trunc("hour", F.col("published_at")))
    neg = (
        base_hour.filter(F.col("sentiment_pred") == "negatif")
        .groupBy("operator", "hour_bucket")
        .agg(F.count(F.lit(1)).cast("long").alias("negative_count"))
    )
    min_h, max_h = base_hour.agg(F.min("hour_bucket"), F.max("hour_bucket")).collect()[0]
    operators: List[str] = [
        r[0] for r in base_hour.select("operator").distinct().orderBy("operator").collect()
    ]
    grid = (
        spark.createDataFrame([(o,) for o in operators], "operator string")
        .withColumn(
            "hour_bucket",
            F.explode(F.sequence(F.lit(min_h), F.lit(max_h), F.expr("interval 1 hour"))),
        )
    )
    filled = (
        grid.join(neg, ["operator", "hour_bucket"], "left")
        .fillna(0, subset=["negative_count"])
        .cache()
    )
    w = (
        Window.partitionBy("operator")
        .orderBy("hour_bucket")
        .rowsBetween(-window_hours, -1)
    )
    scored = (
        filled.withColumn("baseline_hours", F.count(F.lit(1)).over(w).cast("long"))
        .withColumn("baseline_mean", F.avg("negative_count").over(w).cast("double"))
        .withColumn("baseline_std", F.stddev("negative_count").over(w).cast("double"))
        .withColumn(
            "z_score",
            F.when(
                (F.col("baseline_hours") >= min_baseline)
                & F.col("baseline_std").isNotNull()
                & (F.col("baseline_std") > 0),
                (F.col("negative_count") - F.col("baseline_mean")) / F.col("baseline_std"),
            ).otherwise(F.lit(None).cast("double")),
        )
    )
    stats = scored.agg(
        F.count("*").alias("grid_rows"),
        F.sum((F.col("z_score").isNotNull()).cast("int")).alias("evaluated_rows"),
        F.sum(
            (
                (F.col("baseline_hours") >= min_baseline)
                & (F.col("baseline_std") == 0)
            ).cast("int")
        ).alias("zero_std_rows"),
        F.sum(
            (
                (F.col("baseline_hours") >= min_baseline)
                & (F.col("baseline_std") == 0)
                & (F.col("negative_count") > 0)
            ).cast("int")
        ).alias("zero_std_skipped_spikes"),
    ).collect()[0]
    flagged = scored.filter(
        F.col("z_score").isNotNull() & (F.col("z_score") >= F.lit(z_threshold))
    )
    flagged_count = flagged.count()
    if flagged_count == 0:
        out = spark.createDataFrame([], SPIKES_SCHEMA)
    else:
        out = (
            flagged.withColumn("gold_processed_ts", F.current_timestamp())
            .select(*SPIKES_COLUMNS)
            .orderBy(F.desc("z_score"), "operator", "hour_bucket")
        )
    write_delta(out, path)

    check = spark.read.format("delta").load(path)
    verify = check.agg(
        F.count("*").alias("rows"),
        F.min("z_score").alias("min_z"),
        F.max("z_score").alias("max_z"),
        F.sum(
            F.when(
                (F.col("z_score") < F.lit(z_threshold))
                | F.col("z_score").isNull()
                | F.col("operator").isNull()
                | F.col("hour_bucket").isNull(),
                1,
            ).otherwise(0)
        ).alias("bad_rows"),
    ).collect()[0]
    assert verify["rows"] == flagged_count, (verify["rows"], flagged_count)
    assert verify["bad_rows"] == 0, verify["bad_rows"]
    by_op = check.groupBy("operator").count().orderBy("operator").collect()
    by_op_str = " ".join(f"{r[0]}={r[1]}" for r in by_op) if by_op else "none"
    print(
        f"SPIKES_STATS grid_rows={stats['grid_rows']} evaluated_rows={stats['evaluated_rows']} "
        f"zero_std_skipped={stats['zero_std_skipped_spikes']} window_hours={window_hours} "
        f"min_baseline={min_baseline} z_threshold={z_threshold} flagged={flagged_count}"
    )
    print(f"SPIKES_BY_OPERATOR {by_op_str}")
    if flagged_count:
        print(
            f"SPIKES_Z_RANGE min_z={verify['min_z']:.4f} max_z={verify['max_z']:.4f}"
        )
        for r in check.orderBy(F.desc("z_score"), "operator", "hour_bucket").limit(10).collect():
            print(
                f"SPIKE_TOP operator={r['operator']} hour_bucket={r['hour_bucket']} "
                f"negative_count={r['negative_count']} baseline_mean={r['baseline_mean']:.4f} "
                f"baseline_std={r['baseline_std']:.4f} z_score={r['z_score']:.4f}"
            )
    print(f"SPIKES_OK rows={verify['rows']}")
    filled.unpersist()


def main() -> None:
    args = parse_args()
    cfg = require_env(("MINIO_BUCKET",))
    bucket = cfg["MINIO_BUCKET"]
    silver_path = args.silver_path or os.getenv(
        "SILVER_TABLE_PATH", f"s3a://{bucket}/silver/comments"
    )
    scored_path = args.scored_path or os.getenv(
        "SCORED_TABLE_PATH", f"s3a://{bucket}/silver_scored/comments"
    )
    gold_root = args.gold_root or f"s3a://{bucket}/gold"
    hourly_path = f"{gold_root}/operator_hourly"
    cube_path = f"{gold_root}/cube_trends"
    spikes_path = f"{gold_root}/spikes"

    spark = build_spark("gold-batch-rebuild")
    spark.sparkContext.setLogLevel("WARN")

    for path in (hourly_path, cube_path, spikes_path):
        print(f"GOLD_EXISTING path={path} rows={existing_rows(spark, path)}")

    silver = spark.read.format("delta").load(silver_path)
    scored = spark.read.format("delta").load(scored_path)
    silver_rows = silver.count()
    scored_rows = scored.count()
    base = (
        silver.filter(
            (F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False))
            & ~F.col("comment_id").like("cdc-%")
        )
        .join(
            scored.select("comment_id", "sentiment_pred", "theme_pred"),
            "comment_id",
            "inner",
        )
        .cache()
    )
    matched = base.count()
    null_preds = base.filter(
        F.col("sentiment_pred").isNull()
        | F.col("theme_pred").isNull()
        | F.col("published_at").isNull()
        | F.col("operator").isNull()
    ).count()
    print(
        f"GOLD_INPUT silver_rows={silver_rows} scored_rows={scored_rows} "
        f"matched_rows={matched} null_pred_or_key_rows={null_preds}"
    )
    assert matched == scored_rows, (matched, scored_rows)
    assert null_preds == 0, null_preds

    build_operator_hourly(spark, base, matched, hourly_path)
    build_cube(spark, base, matched, cube_path)
    build_spikes(
        spark,
        base,
        spikes_path,
        window_hours=args.window_hours,
        min_baseline=args.min_baseline,
        z_threshold=args.z_threshold,
    )

    hourly_rows = spark.read.format("delta").load(hourly_path).count()
    cube_rows = spark.read.format("delta").load(cube_path).count()
    spike_rows = spark.read.format("delta").load(spikes_path).count()
    print(
        f"GOLD_BUILD_OK hourly_rows={hourly_rows} cube_rows={cube_rows} "
        f"spike_rows={spike_rows} gold_root={gold_root}"
    )
    base.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
