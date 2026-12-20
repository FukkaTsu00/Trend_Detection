"""Export misclassified test rows for the report (Task 6).

Loads the best saved models (s3a://<bucket>/models/<task>) and their JSON
metadata, rebuilds the same labeled test split (seed 42, video_id), predicts
test rows, and writes up to 15 lowest-confidence misclassified rows per task
(deterministic order) to data/exports/misclassified_test.csv.

Columns: task, comment_id, video_id, operator, text, true, predicted, confidence

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/ml/error_analysis.py
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Dict, List

import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, types as T

from common import build_spark, require_env

_ML_DIR = os.path.dirname(os.path.abspath(__file__))
if _ML_DIR not in sys.path:
    sys.path.insert(0, _ML_DIR)
from features import add_text_norm  # noqa: E402
from split import assign_video_splits  # noqa: E402

TASKS = ("sentiment", "theme")
DEFAULT_LABELS = "/opt/data/annotation_sample_v2_annotated.csv"
DEFAULT_OUT = "/opt/data/exports/misclassified_test.csv"
DEFAULT_SEED = 42
DEFAULT_PER_TASK = 15
INPUT_SCHEMA = T.StructType(
    [
        T.StructField("comment_id", T.StringType()),
        T.StructField("video_id", T.StringType()),
        T.StructField("operator", T.StringType()),
        T.StructField("text", T.StringType()),
        T.StructField("true", T.StringType()),
    ]
)
OUTPUT_COLUMNS = [
    "task", "comment_id", "video_id", "operator", "text", "true", "predicted", "confidence",
]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Export misclassified test rows")
    p.add_argument("--labels", default=DEFAULT_LABELS)
    p.add_argument("--models-root", default=None)
    p.add_argument("--out", default=DEFAULT_OUT)
    p.add_argument("--per-task", type=int, default=DEFAULT_PER_TASK)
    p.add_argument("--seed", type=int, default=DEFAULT_SEED)
    return p.parse_args()


def load_labeled_pdf(path: str) -> pd.DataFrame:
    pdf = pd.read_csv(path, encoding="utf-8-sig", dtype=str, keep_default_na=False)
    for col in ("sentiment", "theme"):
        pdf[col] = pdf[col].str.strip()
    keep = (
        (pdf["sentiment"] != "")
        & (pdf["theme"] != "")
        & (pdf["sentiment"] != "incertain")
        & (pdf["theme"] != "incertain")
    )
    return pdf[keep].copy()


def load_meta(spark: SparkSession, uri: str) -> Dict:
    lines = [row["value"] for row in spark.read.text(uri).collect()]
    return json.loads("\n".join(lines))


def predict_task(
    spark: SparkSession, test_pdf: pd.DataFrame, task: str, models_root: str
) -> pd.DataFrame:
    meta_path = f"{models_root}/{task}_meta.json"
    model_path = f"{models_root}/{task}"
    meta = load_meta(spark, meta_path)
    classes: List[str] = list(meta["classes"])
    use_map = bool(meta["use_arabizi_map"])

    rows = [
        (r.comment_id, r.video_id, r.operator, r.text, r.true_label)
        for r in test_pdf.itertuples(index=False)
    ]
    df = spark.createDataFrame(rows, schema=INPUT_SCHEMA)
    df = add_text_norm(df, use_arabizi_map=use_map, input_col="text", output_col="text_norm")
    model = PipelineModel.load(model_path)
    preds = (
        model.transform(df)
        .select(
            "comment_id",
            "video_id",
            "operator",
            "text",
            "true",
            "pred_idx",
            vector_to_array("probability").alias("probs"),
        )
        .toPandas()
    )
    preds["predicted"] = [classes[int(i)] for i in preds["pred_idx"]]
    preds["confidence"] = preds["probs"].map(lambda arr: float(max(arr)))
    preds["task"] = task
    return preds


def main() -> None:
    args = parse_args()
    cfg = require_env(("MINIO_BUCKET",))
    models_root = args.models_root or f"s3a://{cfg['MINIO_BUCKET']}/models"

    pdf = load_labeled_pdf(args.labels)
    pairs = list({
        (str(v), str(o) if str(o).strip() else "unknown")
        for v, o in zip(pdf["video_id"], pdf["operator"])
    })
    split_map = assign_video_splits(pairs, seed=args.seed)
    pdf["split"] = pdf["video_id"].map(split_map)

    spark = build_spark("error-analysis")
    spark.sparkContext.setLogLevel("WARN")

    frames: List[pd.DataFrame] = []
    for task, label_col in (("sentiment", "sentiment"), ("theme", "theme")):
        test_pdf = pdf[pdf["split"] == "test"].copy()
        test_pdf = test_pdf.rename(columns={"content_clean": "text", label_col: "true_label"})
        preds = predict_task(spark, test_pdf[["comment_id", "video_id", "operator", "text", "true_label"]], task, models_root)
        mis = preds[preds["true"] != preds["predicted"]].copy()
        mis = mis.sort_values(["confidence", "comment_id"], ascending=[True, True]).reset_index(drop=True)
        exported = mis.head(args.per_task).copy()
        if len(exported) < args.per_task:
            print(
                f"SHORTFALL task={task} requested={args.per_task} available={len(mis)} "
                f"exported={len(exported)} (not padded)"
            )
        exported["confidence"] = exported["confidence"].round(4)
        frames.append(exported[OUTPUT_COLUMNS])
        print(
            f"MISCLASSIFIED task={task} test_rows={len(preds)} misclassified={len(mis)} "
            f"rate={(len(mis) / len(preds)):.4f} exported={len(exported)}"
        )

    out_pdf = pd.concat(frames, ignore_index=True)
    out_dir = os.path.dirname(args.out)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    out_pdf.to_csv(args.out, index=False, columns=OUTPUT_COLUMNS, encoding="utf-8-sig")
    print(f"ERROR_ANALYSIS_OK rows={len(out_pdf)} path={args.out} per_task={args.per_task}")
    spark.stop()


if __name__ == "__main__":
    main()
