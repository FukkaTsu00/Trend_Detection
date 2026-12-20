"""RGPD erasure request: append to governance Delta and apply DELETE+VACUUM.

Bronze and Silver rows for the author are physically removed; Kafka is left
untouched (retention applies). Gold has no author_hash, and the Silver stream
is read with skipChangeCommits, so a Silver delete never opens a Gold batch.
The affected (operator, hour_bucket) keys are collected first, then rebuilt
from Silver after the delete. The retentionDurationCheck is disabled ONLY in
this administrative script, never in the streaming jobs.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F, types as T

from common import build_spark, require_env

cfg = require_env(("MINIO_BUCKET", "ERASURE_PATH"))
BUCKET = cfg["MINIO_BUCKET"]
ERASURE_PATH = cfg["ERASURE_PATH"]
BRONZE_PATH = f"s3a://{BUCKET}/bronze/comments"
SILVER_PATH = f"s3a://{BUCKET}/silver/comments"
GOLD_PATH = f"s3a://{BUCKET}/gold/operator_hourly"

REQUEST_SCHEMA = T.StructType([
    T.StructField("author_hash", T.StringType()),
    T.StructField("requested_at", T.TimestampType()),
    T.StructField("reason", T.StringType()),
    T.StructField("status", T.StringType()),
])


def erase_table(spark, path: str, author_hash: str, label: str) -> int:
    if not DeltaTable.isDeltaTable(spark, path):
        print(f"ERASURE_SKIP {label} table_absent path={path}")
        return 0
    table = DeltaTable.forPath(spark, path)
    if "author_hash" not in table.toDF().columns:
        print(f"ERASURE_SKIP {label} no_author_hash path={path}")
        return 0
    before = table.toDF().filter(F.col("author_hash") == author_hash).count()
    table.delete(F.col("author_hash") == author_hash)
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    spark.sql(f"VACUUM delta.`{path}` RETAIN 0 HOURS")
    print(f"ERASURE_APPLIED {label} deleted={before} path={path}")
    return before


def gold_keys_for_author(spark, author_hash: str):
    """Buckets to rebuild, captured before the Silver rows are deleted."""
    if not DeltaTable.isDeltaTable(spark, SILVER_PATH):
        print(f"ERASURE_SKIP gold silver_absent path={SILVER_PATH}")
        return None
    from gold_stream import label_operator

    silver = spark.read.format("delta").load(SILVER_PATH)
    keys = (
        label_operator(silver)
        .filter(F.col("author_hash") == author_hash)
        .filter(F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False))
        .withColumn("hour_bucket", F.date_trunc("hour", "published_at"))
        .where(F.col("hour_bucket").isNotNull())
        .select("operator", "hour_bucket")
        .distinct()
        .cache()
    )
    n_keys = keys.count()
    print(f"ERASURE_GOLD_KEYS author_hash={author_hash} keys={n_keys}")
    return keys


def apply_author(spark, author_hash: str, skip_gold: bool) -> None:
    keys = None if skip_gold else gold_keys_for_author(spark, author_hash)
    try:
        bronze = erase_table(spark, BRONZE_PATH, author_hash, "bronze")
        silver = erase_table(spark, SILVER_PATH, author_hash, "silver")
        gold_buckets = 0
        if keys is not None:
            from gold_stream import rebuild_buckets

            groups, gold_buckets = rebuild_buckets(spark, keys)
            print(f"ERASURE_GOLD keys={gold_buckets} groups={groups}")
        print(
            f"ERASURE_DONE author_hash={author_hash} bronze={bronze} "
            f"silver={silver} gold_buckets={gold_buckets} kafka=untouched"
        )
    finally:
        if keys is not None:
            keys.unpersist()


def apply_only(spark, skip_gold: bool = False) -> None:
    """Reapply every known request after a Kappa rebuild."""
    if not DeltaTable.isDeltaTable(spark, ERASURE_PATH):
        print("ERASURE_REAPPLY requests=0 (no governance table)")
        return
    requests = (spark.read.format("delta").load(ERASURE_PATH)
                .select("author_hash").distinct().collect())
    hashes = [r[0] for r in requests if r[0]]
    print(f"ERASURE_REAPPLY requests={len(hashes)}")
    for h in hashes:
        apply_author(spark, h, skip_gold)


def main() -> None:
    p = argparse.ArgumentParser(description="Append and apply a GDPR erasure request")
    p.add_argument("--author-hash", required=True)
    p.add_argument("--reason", default="demo-erasure")
    p.add_argument("--apply-only", action="store_true", help="Reapply existing requests without appending")
    p.add_argument("--skip-gold", action="store_true", help="Gold not built yet")
    args = p.parse_args()

    spark = build_spark("gdpr-erasure")
    spark.sparkContext.setLogLevel("WARN")

    if not DeltaTable.isDeltaTable(spark, ERASURE_PATH):
        (DeltaTable.createIfNotExists(spark).location(ERASURE_PATH)
         .addColumns(REQUEST_SCHEMA).execute())
    if not args.apply_only:
        row = (args.author_hash, datetime.now(timezone.utc), args.reason, "requested")
        schema = T.StructType([
            T.StructField("author_hash", T.StringType()),
            T.StructField("requested_at", T.TimestampType()),
            T.StructField("reason", T.StringType()),
            T.StructField("status", T.StringType()),
        ])
        spark.createDataFrame([row], schema).write.format("delta").mode("append").save(ERASURE_PATH)

    if args.apply_only:
        apply_only(spark, skip_gold=args.skip_gold)
    else:
        apply_author(spark, args.author_hash, skip_gold=args.skip_gold)
    spark.stop()


if __name__ == "__main__":
    main()
