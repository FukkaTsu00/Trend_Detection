"""Deterministic, label-free train/val/test split by video_id (seed 42).

Target proportions are 70/15/15. Split totals use largest-remainder rounding
and are then distributed across operators proportionally to their video counts
(each operator keeps at least one train video; every operator is represented in
val and test when it has enough videos). Videos are shuffled per operator with
``random.Random(seed)``, so the same Silver video list always gives the same
assignment. No label is read here.

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/ml/split.py
"""
from __future__ import annotations

import argparse
import csv
import math
import os
import random
from typing import Dict, Iterable, List, Optional, Tuple

from pyspark.sql import functions as F

from common import build_spark, require_env

DEFAULT_SEED = 42
DEFAULT_OUT = "/opt/data/video_split.csv"
SPLIT_ORDER = ("train", "val", "test")
SPLIT_FRACTIONS = {"train": 0.70, "val": 0.15, "test": 0.15}


def _largest_remainder(
    keys: List[str],
    weights: Dict[str, float],
    target: int,
    caps: Optional[Dict[str, int]] = None,
    order: Optional[List[str]] = None,
) -> Dict[str, int]:
    """Allocate ``target`` units proportionally to ``weights`` (largest remainder)."""
    target = max(0, int(target))
    if caps is not None:
        cap = {k: max(0, int(caps[k])) for k in keys}
        target = min(target, sum(cap.values()))
    else:
        cap = {k: target for k in keys}
    total_weight = sum(float(weights[k]) for k in keys)
    if target == 0 or total_weight <= 0:
        return {k: 0 for k in keys}
    quotas = {k: target * float(weights[k]) / total_weight for k in keys}
    alloc = {k: min(int(math.floor(quotas[k])), cap[k]) for k in keys}
    remaining = target - sum(alloc.values())
    tie_rank = {k: i for i, k in enumerate(order)} if order else {k: i for i, k in enumerate(sorted(keys))}
    ranked = sorted(keys, key=lambda k: (-(quotas[k] - math.floor(quotas[k])), tie_rank[k]))
    while remaining > 0:
        moved = False
        for key in ranked:
            if remaining == 0:
                break
            if alloc[key] < cap[key]:
                alloc[key] += 1
                remaining -= 1
                moved = True
        if not moved:
            break
    return alloc


def assign_video_splits(
    videos: Iterable[Tuple[str, str]], seed: int = DEFAULT_SEED
) -> Dict[str, str]:
    """Return ``{video_id: split}`` for ``(video_id, operator)`` pairs."""
    video_op: Dict[str, str] = {}
    for video_id, operator in videos:
        video_id = (video_id or "").strip()
        operator = (operator or "").strip() or "unknown"
        if not video_id:
            continue
        if video_id in video_op and video_op[video_id] != operator:
            raise ValueError(f"video_id {video_id!r} has multiple operators")
        video_op[video_id] = operator
    if not video_op:
        return {}

    by_operator: Dict[str, List[str]] = {}
    for video_id, operator in video_op.items():
        by_operator.setdefault(operator, []).append(video_id)
    operators = sorted(by_operator)
    counts = {op: len(by_operator[op]) for op in operators}
    total = len(video_op)

    targets = _largest_remainder(
        list(SPLIT_ORDER), SPLIT_FRACTIONS, total, order=list(SPLIT_ORDER)
    )

    # Reserve at least one train and one test video per operator before val,
    # and at least one train video per operator before test.
    val_alloc = _largest_remainder(
        operators,
        counts,
        targets["val"],
        caps={op: max(0, counts[op] - 2) for op in operators},
    )
    after_val = {op: counts[op] - val_alloc[op] for op in operators}
    test_alloc = _largest_remainder(
        operators,
        after_val,
        targets["test"],
        caps={op: max(0, after_val[op] - 1) for op in operators},
    )
    train_alloc = {
        op: counts[op] - val_alloc[op] - test_alloc[op] for op in operators
    }

    rng = random.Random(seed)
    assignment: Dict[str, str] = {}
    for op in operators:
        ids = sorted(by_operator[op])
        rng.shuffle(ids)
        n_train = train_alloc[op]
        n_val = val_alloc[op]
        for i, video_id in enumerate(ids):
            if i < n_train:
                assignment[video_id] = "train"
            elif i < n_train + n_val:
                assignment[video_id] = "val"
            else:
                assignment[video_id] = "test"
    return assignment


def load_videos_from_silver(spark, silver_path: str) -> List[Tuple[str, str]]:
    """Distinct (video_id, operator) from real Silver rows (cdc-% excluded)."""
    df = spark.read.format("delta").load(silver_path)
    rows = (
        df.filter(
            (F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False))
            & ~F.col("comment_id").like("cdc-%")
        )
        .select(
            F.col("video_id"),
            F.coalesce(F.col("operator"), F.lit("unknown")).alias("operator"),
        )
        .where(F.col("video_id").isNotNull())
        .distinct()
        .collect()
    )
    return [(row["video_id"], row["operator"]) for row in rows]


def write_split_csv(
    assignment: Dict[str, str], video_op: Dict[str, str], path: str
) -> None:
    out_dir = os.path.dirname(path)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(path, "w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["video_id", "operator", "split"])
        for video_id in sorted(assignment, key=lambda v: (video_op[v], assignment[v], v)):
            writer.writerow([video_id, video_op[video_id], assignment[video_id]])


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Label-free video-level train/val/test split")
    p.add_argument("--seed", type=int, default=DEFAULT_SEED)
    p.add_argument("--silver-path", default=None)
    p.add_argument("--out", default=DEFAULT_OUT)
    return p.parse_args()


def main() -> None:
    args = parse_args()
    cfg = require_env(("MINIO_BUCKET",))
    silver_path = args.silver_path or os.getenv(
        "SILVER_TABLE_PATH", f"s3a://{cfg['MINIO_BUCKET']}/silver/comments"
    )
    spark = build_spark("video-split")
    spark.sparkContext.setLogLevel("WARN")

    videos = load_videos_from_silver(spark, silver_path)
    video_op = {video_id: operator for video_id, operator in videos}
    assignment = assign_video_splits(videos, seed=args.seed)
    write_split_csv(assignment, video_op, args.out)

    totals = {s: sum(1 for v in assignment.values() if v == s) for s in SPLIT_ORDER}
    operators = sorted(set(video_op.values()))
    print(f"SPLIT_VIDEOS {len(assignment)} SEED {args.seed}")
    print("SPLIT_SUMMARY split videos pct")
    for split in SPLIT_ORDER:
        pct = 100.0 * totals[split] / len(assignment) if assignment else 0.0
        print(f"SPLIT_ROW {split} {totals[split]} {pct:.1f}")
    print("SPLIT_OP_ROW operator train val test total")
    for op in operators:
        op_ids = [v for v, o in video_op.items() if o == op]
        row = {s: sum(1 for v in op_ids if assignment[v] == s) for s in SPLIT_ORDER}
        print(f"SPLIT_OP_ROW {op} {row['train']} {row['val']} {row['test']} {len(op_ids)}")
    for video_id in sorted(assignment, key=lambda v: (video_op[v], assignment[v], v)):
        print(f"SPLIT_VIDEO_ROW {video_id} {video_op[video_id]} {assignment[video_id]}")
    print(
        f"SPLIT_OK videos={len(assignment)} seed={args.seed} "
        f"train={totals['train']} val={totals['val']} test={totals['test']} out={args.out}"
    )
    spark.stop()


if __name__ == "__main__":
    main()
