"""RGPD erasure request: append to governance Delta and apply DELETE+VACUUM.

Bronze and Silver rows for the author are physically removed; Kafka is left
untouched (retention applies). The retentionDurationCheck is disabled ONLY in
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
        bronze = erase_table(spark, BRONZE_PATH, h, "bronze")
        silver = erase_table(spark, SILVER_PATH, h, "silver")
        gold = 0 if skip_gold else erase_table(spark, GOLD_PATH, h, "gold")
        print(f"ERASURE_DONE author_hash={h} bronze={bronze} silver={silver} gold={gold} kafka=untouched")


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
        spark.stop()
        return
    else:
        bronze = erase_table(spark, BRONZE_PATH, args.author_hash, "bronze")
        silver = erase_table(spark, SILVER_PATH, args.author_hash, "silver")
        gold = 0 if args.skip_gold else erase_table(spark, GOLD_PATH, args.author_hash, "gold")
        print(f"ERASURE_DONE author_hash={args.author_hash} bronze={bronze} silver={silver} gold={gold} kafka=untouched")
    spark.stop()


if __name__ == "__main__":
    main()
