"""Step 1 diagnostic: find channel-owner reply candidates in Silver (read-only).

A candidate is an author_hash with >= --min-replies replies (parent_id set) on
the same video_id. For each candidate we report the most common opening and
closing 5-word phrase plus two example texts, so a human can decide which
authors are the channel owner (templated answers), not viewers.

Writes the report to data/exports/owner_replies.txt (gitignored) and prints it.

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/ml/inspect_owner_replies.py
"""
from __future__ import annotations

import argparse
import os
from collections import Counter
from typing import Iterable, List

from pyspark.sql import functions as F

from common import build_spark, require_env

cfg = require_env(("MINIO_BUCKET",))
SILVER_PATH = os.getenv("SILVER_TABLE_PATH", f"s3a://{cfg['MINIO_BUCKET']}/silver/comments")
REPORT_PATH = os.getenv("OWNER_REPORT_PATH", "/opt/data/exports/owner_replies.txt")


def flat(text: str) -> str:
    return " ".join((text or "").split())


def top_phrase(texts: Iterable[str], n: int = 5) -> tuple:
    counter = Counter(" ".join(flat(t).split()[:n]) for t in texts)
    if not counter:
        return ("", 0)
    phrase, count = counter.most_common(1)[0]
    return (phrase, count)


def examples(texts: List[str], limit: int = 2, width: int = 110) -> List[str]:
    out = []
    for text in texts[:limit]:
        clean = flat(text)
        out.append(clean[:width] + ("..." if len(clean) > width else ""))
    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--min-replies", type=int, default=5)
    p.add_argument("--out", default=REPORT_PATH)
    args = p.parse_args()

    spark = build_spark("owner-replies-inspect")
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.format("delta").load(SILVER_PATH)
    replies = df.filter(F.col("parent_id").isNotNull() & F.col("author_hash").isNotNull())

    grouped = (
        replies.groupBy("author_hash", "video_id", "operator")
        .agg(F.count("*").alias("reply_count"))
        .filter(F.col("reply_count") >= args.min_replies)
    )
    candidates = grouped.collect()
    print(f"CANDIDATE_GROUPS {len(candidates)} min_replies={args.min_replies}")

    lines: List[str] = []
    if not candidates:
        print("NO_CANDIDATES")
        return

    keys = [(row["author_hash"], row["video_id"]) for row in candidates]
    key_df = spark.createDataFrame(keys, ["author_hash", "video_id"])
    rows = (
        replies.join(key_df, ["author_hash", "video_id"])
        .select("author_hash", "video_id", "operator", "content_clean", "published_at")
        .toPandas()
    )

    lines.append(
        "author_hash | video_id | operator | replies | top_opening(freq) | top_closing(freq) | examples"
    )
    for row in sorted(candidates, key=lambda r: r["reply_count"], reverse=True):
        key = (row["author_hash"], row["video_id"])
        subset = rows[(rows["author_hash"] == key[0]) & (rows["video_id"] == key[1])]
        texts = subset["content_clean"].tolist()
        opening, open_freq = top_phrase(texts)
        # proper closing: last 5 words in original order
        closing_counter = Counter(" ".join(flat(t).split()[-5:]) for t in texts)
        closing, close_freq = closing_counter.most_common(1)[0] if closing_counter else ("", 0)

        ex = examples(texts)
        lines.append(
            f"{key[0]} | {key[1]} | {row['operator']} | {row['reply_count']} | "
            f"{opening!r} ({open_freq}) | {closing!r} ({close_freq}) | {ex}"
        )

    # Same hash on several videos (useful context, not an exclusion signal).
    per_author = Counter(r["author_hash"] for r in candidates)
    multi = {h: c for h, c in per_author.items() if c > 1}

    lines.append("")
    lines.append(f"TOTAL_CANDIDATE_GROUPS {len(candidates)} DISTINCT_AUTHORS {len(per_author)}")
    lines.append(f"AUTHORS_ON_MULTIPLE_VIDEOS {len(multi)}")
    for author, count in sorted(multi.items(), key=lambda kv: -kv[1]):
        lines.append(f"MULTI_VIDEO {author} videos={count}")

    # Impact on the current annotation sample (how many rows are candidate replies).
    sample_path = os.getenv("ANNOTATION_SAMPLE", "/opt/data/annotation_sample.csv")
    if os.path.exists(sample_path):
        import pandas as pd

        sample_ids = pd.read_csv(sample_path, encoding="utf-8-sig", dtype=str)["comment_id"].tolist()
        sample_df = spark.createDataFrame([(cid,) for cid in sample_ids], ["comment_id"])
        impact = (
            sample_df.join(df.select("comment_id", "author_hash"), "comment_id")
            .groupBy("author_hash").count().orderBy(F.desc("count")).collect()
        )
        lines.append("")
        lines.append(f"SAMPLE_IMPACT sample={len(sample_ids)}")
        for row in impact:
            if row["author_hash"] in per_author:
                lines.append(f"SAMPLE_AUTHOR {row['author_hash']} rows={row['count']}")

    text = "\n".join(lines)
    out_dir = os.path.dirname(args.out)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as handle:
        handle.write(text + "\n")
    print(text)
    print(f"REPORT_OK path={args.out}")
    spark.stop()


if __name__ == "__main__":
    main()
