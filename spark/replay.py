"""Controlled Kappa replay with erasure reapplication.

Order matters: rebuild Bronze from Kafka -> reapply all governance erasure
requests -> rebuild Silver -> rebuild Gold. If erasures are replayed first,
rebuilding Bronze would reintroduce the erased rows.

Report rows/s (not p50/p95): latency percentiles are only meaningful in live
mode with the generator running.
"""
from __future__ import annotations

import os
import time

from common import build_spark, require_env
from bronze_stream import run as bronze_run
from erasure_admin import apply_only as erasure_run
from silver_stream import run as silver_run
from gold_stream import run as gold_run

CFG = require_env(("MINIO_BUCKET", "CHECKPOINT_ROOT"))
BUCKET = CFG["MINIO_BUCKET"]
CHECKPOINT_ROOT = CFG["CHECKPOINT_ROOT"]


def delete_path(spark, path: str) -> None:
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    fs.delete(hpath, True)


def reset_outputs() -> None:
    """Full rebuild: remove derived tables and their streaming checkpoints."""
    spark = build_spark("replay-reset")
    for path in (
        f"s3a://{BUCKET}/bronze/comments",
        f"s3a://{BUCKET}/silver/comments",
        f"s3a://{BUCKET}/silver_quarantine/comments",
        f"s3a://{BUCKET}/gold/operator_hourly",
        f"{CHECKPOINT_ROOT}/bronze_comments",
        f"{CHECKPOINT_ROOT}/silver_comments",
        f"{CHECKPOINT_ROOT}/gold_operator_hourly",
    ):
        delete_path(spark, path)
    print("REPLAY_RESET derived tables and checkpoints removed")
    spark.stop()


def main() -> None:
    reset_outputs()
    t0 = time.monotonic()
    bronze_run("replay")
    t_bronze = time.monotonic()
    erasure_spark = build_spark("gdpr-erasure-replay")
    erasure_spark.sparkContext.setLogLevel("WARN")
    erasure_run(erasure_spark)
    erasure_spark.stop()
    t_erasure = time.monotonic()
    silver_run("replay")
    t_silver = time.monotonic()
    gold_run("replay")
    t_end = time.monotonic()

    spark = build_spark("replay-summary")
    bucket = os.getenv("MINIO_BUCKET", "lakehouse")
    bronze = spark.read.format("delta").load(f"s3a://{bucket}/bronze/comments").count()
    silver = spark.read.format("delta").load(f"s3a://{bucket}/silver/comments").count()
    gold = spark.read.format("delta").load(f"s3a://{bucket}/gold/operator_hourly").count()
    total = t_end - t0
    print(
        f"REPLAY_SUMMARY bronze={bronze} silver={silver} gold={gold} "
        f"seconds={total:.1f} rows_per_s={bronze / total:.1f} "
        f"stages=bronze:{t_bronze-t0:.1f}s,erasure:{t_erasure-t_bronze:.1f}s,"
        f"silver:{t_silver-t_erasure:.1f}s,gold:{t_end-t_silver:.1f}s"
    )
    spark.stop()


if __name__ == "__main__":
    main()
