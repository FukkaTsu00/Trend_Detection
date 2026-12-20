"""Read-only diagnostic: top authors overall and examples for one author hash.

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/ml/inspect_authors.py \
      --hash 4911dda496878c95f9bdf05eb0dc8f5d8dda285d10812c6b059ff05492636cb5 --examples 5 --top 10
"""
from __future__ import annotations

import argparse
import os

from pyspark.sql import functions as F

from common import build_spark, require_env

cfg = require_env(("MINIO_BUCKET",))
SILVER_PATH = os.getenv("SILVER_TABLE_PATH", f"s3a://{cfg['MINIO_BUCKET']}/silver/comments")


def one_line(text: str, width: int = 140) -> str:
    clean = " ".join((text or "").split())
    return clean[:width] + ("..." if len(clean) > width else "")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--hash", default="")
    p.add_argument("--examples", type=int, default=5)
    p.add_argument("--top", type=int, default=10)
    p.add_argument("--silver-path", default=SILVER_PATH)
    args = p.parse_args()

    spark = build_spark("authors-inspect")
    spark.sparkContext.setLogLevel("WARN")
    df = spark.read.format("delta").load(args.silver_path)

    if args.hash:
        rows = (
            df.filter(F.col("author_hash").startswith(args.hash))
            .orderBy(F.col("published_at").asc())
            .select("author_hash", "video_id", "operator", "content_clean")
            .collect()
        )
        total = len(rows)
        hashes = {r["author_hash"] for r in rows}
        print(f"AUTHOR_EXAMPLES prefix={args.hash} matches={total} hashes={len(hashes)}")
        for r in rows[: args.examples]:
            print(f"  EXAMPLE video={r['video_id']} operator={r['operator']} text={one_line(r['content_clean'])!r}")

    top = (
        df.groupBy("author_hash")
        .agg(
            F.count("*").alias("comments"),
            F.concat_ws(",", F.sort_array(F.collect_set("operator"))).alias("operators"),
            F.countDistinct("video_id").alias("videos"),
            F.min("content_clean").alias("sample_text"),
        )
        .orderBy(F.desc("comments"))
        .limit(args.top)
        .collect()
    )
    print(f"TOP_AUTHORS {args.top} (all comments, root + replies)")
    for rank, r in enumerate(top, 1):
        print(
            f"  #{rank:2} comments={r['comments']:4} videos={r['videos']:2} "
            f"operators={r['operators']:26} hash={r['author_hash']} sample={one_line(r['sample_text'], 90)!r}"
        )
    spark.stop()


if __name__ == "__main__":
    main()
