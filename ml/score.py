"""Score all real Silver comments with the saved sentiment/theme models (Task 7).

- Reads Silver, keeps real rows only: is_synthetic = false AND comment_id NOT
  LIKE 'cdc-%' (the test rows).
- Loads s3a://<bucket>/models/<task> and <task>_meta.json (chosen arabizi flag
  and class order from training).
- Normalizes per task with add_text_norm(use_arabizi_map from meta), predicts
  with the saved PipelineModel, decodes the label via IndexToString and takes
  vector_to_array(probability) as the probability array (order = classes in
  <task>_meta.json).
- Overwrites Delta table s3a://<bucket>/silver_scored/comments with exactly:
  comment_id, sentiment_pred, theme_pred, sentiment_probs, theme_probs.

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/ml/score.py
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Dict, List

from pyspark.ml import PipelineModel
from pyspark.ml.feature import IndexToString
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, functions as F

from common import build_spark, require_env

_ML_DIR = os.path.dirname(os.path.abspath(__file__))
if _ML_DIR not in sys.path:
    sys.path.insert(0, _ML_DIR)
from features import add_text_norm  # noqa: E402

TASKS = ("sentiment", "theme")
OUTPUT_COLUMNS = [
    "comment_id", "sentiment_pred", "theme_pred", "sentiment_probs", "theme_probs",
]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Score all real Silver comments")
    p.add_argument("--silver-path", default=None)
    p.add_argument("--models-root", default=None)
    p.add_argument("--out", default=None)
    return p.parse_args()


def load_meta(spark: SparkSession, uri: str) -> Dict:
    lines = [row["value"] for row in spark.read.text(uri).collect()]
    return json.loads("\n".join(lines))


def score_task(
    spark: SparkSession,
    df: DataFrame,
    task: str,
    models_root: str,
) -> (DataFrame, Dict):
    meta = load_meta(spark, f"{models_root}/{task}_meta.json")
    classes: List[str] = list(meta["classes"])
    use_map = bool(meta["use_arabizi_map"])
    model = PipelineModel.load(f"{models_root}/{task}")
    normed = add_text_norm(
        df, use_arabizi_map=use_map, input_col="content_clean", output_col="text_norm"
    )
    decoded = IndexToString(
        inputCol="pred_idx", outputCol=f"{task}_pred", labels=classes
    ).transform(model.transform(normed))
    out = decoded.select(
        "comment_id",
        F.col(f"{task}_pred"),
        vector_to_array("probability").alias(f"{task}_probs"),
    )
    print(
        f"SCORE_TASK task={task} use_arabizi_map={use_map} "
        f"classes={','.join(classes)} model={models_root}/{task}"
    )
    return out, meta


def main() -> None:
    args = parse_args()
    cfg = require_env(("MINIO_BUCKET",))
    bucket = cfg["MINIO_BUCKET"]
    silver_path = args.silver_path or os.getenv(
        "SILVER_TABLE_PATH", f"s3a://{bucket}/silver/comments"
    )
    models_root = args.models_root or f"s3a://{bucket}/models"
    out_path = args.out or f"s3a://{bucket}/silver_scored/comments"

    spark = build_spark("score-silver")
    spark.sparkContext.setLogLevel("WARN")

    silver = spark.read.format("delta").load(silver_path)
    total = silver.count()
    real = silver.filter(
        (F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False))
        & ~F.col("comment_id").like("cdc-%")
    ).cache()
    eligible = real.count()
    print(f"SCORE_INPUT silver_rows={total} eligible_real_rows={eligible} excluded={total - eligible}")

    sent_scored, sent_meta = score_task(spark, real, "sentiment", models_root)
    theme_scored, theme_meta = score_task(spark, real, "theme", models_root)
    scored = (
        sent_scored.join(theme_scored, "comment_id", "inner")
        .select(*OUTPUT_COLUMNS)
        .cache()
    )
    print(f"SCORE_ROWS rows={scored.count()}")

    (
        scored.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(out_path)
    )
    print(f"SCORE_WRITTEN path={out_path}")

    check = spark.read.format("delta").load(out_path)
    print(f"SCORE_COLUMNS {','.join(check.columns)}")
    sent_cls = list(sent_meta["classes"])
    theme_cls = list(theme_meta["classes"])
    sent_sum = F.expr("aggregate(sentiment_probs, 0D, (acc, x) -> acc + x)")
    theme_sum = F.expr("aggregate(theme_probs, 0D, (acc, x) -> acc + x)")
    stats = check.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("comment_id").isNull(), 1).otherwise(0)).alias("null_ids"),
        F.sum(
            F.when(
                F.col("sentiment_pred").isNull() | F.col("theme_pred").isNull(), 1
            ).otherwise(0)
        ).alias("null_preds"),
        F.sum(
            F.when(
                (F.size("sentiment_probs") != len(sent_cls))
                | (F.size("theme_probs") != len(theme_cls)),
                1,
            ).otherwise(0)
        ).alias("bad_prob_len_rows"),
        F.max(F.abs(sent_sum - F.lit(1.0))).alias("sent_sum_max_dev"),
        F.max(F.abs(theme_sum - F.lit(1.0))).alias("theme_sum_max_dev"),
    ).collect()[0]
    print(
        f"SCORE_CHECK rows={stats['rows']} null_ids={stats['null_ids']} null_preds={stats['null_preds']} "
        f"bad_prob_len_rows={stats['bad_prob_len_rows']} "
        f"sentiment_prob_sum_max_dev={stats['sent_sum_max_dev']:.8f} "
        f"theme_prob_sum_max_dev={stats['theme_sum_max_dev']:.8f}"
    )
    print(f"SCORE_CLASSES task=sentiment classes={','.join(sent_cls)}")
    print(f"SCORE_CLASSES task=theme classes={','.join(theme_cls)}")
    for task in TASKS:
        dist = (
            check.groupBy(f"{task}_pred").count().orderBy(F.desc("count")).collect()
        )
        detail = " ".join(f"{row[0]}={row[1]}" for row in dist)
        print(f"SCORE_DIST task={task} {detail}")

    assert stats["rows"] == eligible, (stats["rows"], eligible)
    assert stats["null_ids"] == 0 and stats["null_preds"] == 0
    assert stats["bad_prob_len_rows"] == 0
    assert stats["sent_sum_max_dev"] < 1e-6 and stats["theme_sum_max_dev"] < 1e-6
    print(f"SCORE_OK rows={stats['rows']} out={out_path}")
    scored.unpersist()
    real.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
