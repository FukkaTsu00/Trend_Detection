"""Export the stratified annotation sample from Silver (v2).

Rules:
- Exclude is_synthetic=true, comment_id LIKE 'cdc-%', content_clean shorter
  than 3 characters (trimmed), exact duplicates of content_clean, and any
  author_hash listed in the excluded-authors file (one hash per line).
- Draw --n rows (default 1500), fixed seed, stratified proportionally on
  (operator, script).
- `script` is recomputed on the text with leading @mentions and URLs stripped.
- In the exported CSV only, newlines/tabs in content_clean are replaced by a
  single space and spaces are trimmed; the text is otherwise unchanged (no
  normalization, no Arabizi mapping, emojis kept).
- `split_humain` marks --human-test rows (default 200) with 1, stratified the
  same way; all other rows are empty. It is a sampling flag, not a label.
- `sentiment` and `theme` are always empty: labels are never generated here.

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/ml/export_sample.py \
      --n 1500 --seed 42 --human-test 200 \
      --excluded-authors /opt/data/excluded_authors.txt \
      --out /opt/data/annotation_sample_v2.csv
"""
from __future__ import annotations

import argparse
import math
import os
import re
import sys
from typing import Dict, Tuple

import pandas as pd
from pyspark.sql import DataFrame, Window, functions as F

from common import build_spark, require_env

if "/opt" not in sys.path:
    sys.path.insert(0, "/opt")

from ingestion.schemas import detect_script  # noqa: E402

cfg = require_env(("MINIO_BUCKET",))
BUCKET = cfg["MINIO_BUCKET"]
SILVER_PATH = os.getenv("SILVER_TABLE_PATH", f"s3a://{BUCKET}/silver/comments")

OUTPUT_COLUMNS = [
    "comment_id", "video_id", "operator", "script", "content_clean",
    "split_humain", "sentiment", "theme",
]
MIN_CONTENT_LEN = 3

LEADING_MENTION_RE = re.compile(r"^(?:\s*@\S+)+\s*")
URL_RE = re.compile(r"(?:https?://|www\.)\S+", re.IGNORECASE)
LINE_BREAK_RE = re.compile(r"[\r\n\t]+")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Stratified annotation sample from Silver (v2)")
    p.add_argument("--n", type=int, default=1500, help="Target sample size")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--human-test", type=int, default=200, help="Rows flagged split_humain=1")
    p.add_argument("--out", default="/opt/data/annotation_sample_v2.csv")
    p.add_argument("--excluded-authors", default="/opt/data/excluded_authors.txt")
    p.add_argument("--silver-path", default=SILVER_PATH)
    return p.parse_args()


def load_excluded_authors(path: str) -> list:
    if not os.path.exists(path):
        raise FileNotFoundError(f"excluded authors file not found: {path}")
    hashes = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            value = line.strip()
            if value and not value.startswith("#"):
                hashes.append(value)
    return hashes


def load_eligible(spark, silver_path: str, excluded: list) -> DataFrame:
    """Apply exclusion rules with a printed funnel, then deduplicate content_clean."""
    raw = spark.read.format("delta").load(silver_path)
    previous = raw.count()
    print(f"FILTER silver rows={previous}")

    steps = [
        ("is_synthetic_false", F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False)),
        ("cdc_prefix", ~F.col("comment_id").like("cdc-%")),
        ("content_clean_not_null_and_len>=3",
         F.col("content_clean").isNotNull() & (F.length(F.trim(F.col("content_clean"))) >= MIN_CONTENT_LEN)),
        ("excluded_authors", ~F.coalesce(F.col("author_hash").isin(excluded), F.lit(False))),
    ]
    work = raw
    for name, condition in steps:
        work = work.filter(condition)
        kept = work.count()
        print(f"FILTER {name} kept={kept} removed={previous - kept}")
        previous = kept

    window = Window.partitionBy("content_clean").orderBy(
        F.col("published_at").desc_nulls_last(), F.col("comment_id").asc()
    )
    dedup = (
        work.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("operator", F.coalesce(F.col("operator"), F.lit("unknown")))
    )
    kept = dedup.count()
    print(f"FILTER content_clean_duplicates kept={kept} removed={previous - kept}")
    return dedup.select(
        "comment_id", "video_id", "operator", "content_clean", "author_hash", "published_at"
    )


def allocate(counts: Dict[Tuple[str, str], int], target: int) -> Dict[Tuple[str, str], int]:
    """Proportional allocation with largest-remainder rounding, capped by capacity."""
    total = sum(counts.values())
    if total == 0 or target <= 0:
        return {key: 0 for key in counts}
    target = min(target, total)
    quotas = {key: target * value / total for key, value in counts.items()}
    alloc = {key: min(int(math.floor(quotas[key])), counts[key]) for key in counts}
    remaining = target - sum(alloc.values())
    order = sorted(counts, key=lambda k: (-(quotas[k] - math.floor(quotas[k])), k))
    while remaining > 0:
        moved = False
        for key in order:
            if remaining == 0:
                break
            if alloc[key] < counts[key]:
                alloc[key] += 1
                remaining -= 1
                moved = True
        if not moved:
            break
    return alloc


def flatten_export(text: str) -> str:
    """Replace newlines/tabs with a single space and trim; keep everything else."""
    return LINE_BREAK_RE.sub(" ", text).strip()


def script_source(text: str) -> str:
    """detect_script on the text with leading @mentions and URLs stripped."""
    without_mentions = LEADING_MENTION_RE.sub("", text)
    without_urls = URL_RE.sub(" ", without_mentions)
    return detect_script(without_urls)


def main() -> None:
    args = parse_args()
    excluded = load_excluded_authors(args.excluded_authors)
    print(f"EXCLUDED_AUTHORS count={len(excluded)} file={args.excluded_authors}")

    spark = build_spark("annotation-sample-v2")
    spark.sparkContext.setLogLevel("WARN")

    eligible = load_eligible(spark, args.silver_path, excluded).cache()
    total = eligible.count()
    if total < args.n:
        raise RuntimeError(f"only {total} eligible rows, cannot draw {args.n}")

    pdf = eligible.toPandas()
    pdf["content_clean"] = pdf["content_clean"].map(flatten_export)
    pdf["script"] = pdf["content_clean"].map(script_source)

    # Line flattening can merge texts that differed only by line breaks; keep the newest.
    before = len(pdf)
    pdf = (
        pdf.sort_values(["published_at", "comment_id"])
        .drop_duplicates("content_clean", keep="last")
        .reset_index(drop=True)
    )
    print(f"FILTER flattened_duplicates kept={len(pdf)} removed={before - len(pdf)}")
    if len(pdf) < args.n:
        raise RuntimeError(f"only {len(pdf)} eligible rows after flattening, cannot draw {args.n}")

    counts = {(op, sc): int(n) for (op, sc), n in pdf.groupby(["operator", "script"]).size().items()}
    alloc = allocate(counts, args.n)

    print("STRATA operator script available sampled")
    for (op, sc), available in sorted(counts.items()):
        print(f"STRATA_ROW {op} {sc} available={available} sampled={alloc[(op, sc)]}")

    parts = []
    for (op, sc), k in sorted(alloc.items()):
        if k <= 0:
            continue
        group = pdf[(pdf["operator"] == op) & (pdf["script"] == sc)].sort_values("comment_id")
        parts.append(group.sample(n=k, random_state=args.seed))
    sample = (
        pd.concat(parts, ignore_index=True)
        .sort_values(["operator", "script", "comment_id"])
        .reset_index(drop=True)
    )

    # split_humain: stratified proportional flag for the human-labelled test subset.
    sample["split_humain"] = ""
    human_target = min(args.human_test, len(sample))
    sample_counts = {(op, sc): int(n) for (op, sc), n in sample.groupby(["operator", "script"]).size().items()}
    human_alloc = allocate(sample_counts, human_target)

    for (op, sc), k in sorted(human_alloc.items()):
        if k <= 0:
            continue
        idx = pd.Series(sample.index[(sample["operator"] == op) & (sample["script"] == sc)])
        picked = idx.sample(n=k, random_state=args.seed).tolist()
        sample.loc[picked, "split_humain"] = "1"

    sample["sentiment"] = ""
    sample["theme"] = ""

    # Guardrails.
    assert len(sample) == args.n, len(sample)
    assert sample["comment_id"].is_unique
    assert not sample["comment_id"].str.startswith("cdc-").any()
    assert not sample["author_hash"].isin(excluded).any()
    assert not sample["content_clean"].str.contains(LINE_BREAK_RE).any()
    assert (sample["content_clean"].str.len() >= MIN_CONTENT_LEN).all()
    assert (sample["sentiment"] == "").all() and (sample["theme"] == "").all()
    assert int((sample["split_humain"] == "1").sum()) == human_target

    out_dir = os.path.dirname(args.out)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    sample.to_csv(args.out, index=False, columns=OUTPUT_COLUMNS, encoding="utf-8-sig")

    print(
        f"SAMPLE_CHECK rows={len(sample)} unique_ids={sample['comment_id'].nunique()} "
        f"cdc_rows=0 excluded_author_rows=0 newlines=0 human_test={human_target} "
        f"min_len={int(sample['content_clean'].str.len().min())} labels_empty=1"
    )
    print(f"SAMPLE_OK rows={len(sample)} out={args.out} seed={args.seed}")
    spark.stop()


if __name__ == "__main__":
    main()
