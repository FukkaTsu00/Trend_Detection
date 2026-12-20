"""Train sentiment and theme multiclass LogisticRegression models.

- Labels: data/annotation_sample_v2_annotated.csv (trusted hand annotations).
  Rows with empty sentiment/theme or sentiment/theme == "incertain" are dropped;
  nothing else.
- Split by video_id (ml/split.py, seed 42); IDF, StringIndexer and LR are fit on
  train videos only.
- Features: word 1-2 grams + char 2-5 grams -> HashingTF -> IDF (ml/features.py).
- Ablation: arabizi mapping on vs off (ml/normalize.py flag).
- Reports per-class F1, macro F1, accuracy and confusion matrix on val and test,
  class support per split, majority-class baseline row, and an extra human-slice
  metric (split_humain rows that fall in test videos, if any).
- Logs every variant (baseline + off + on) to MLflow; saves the best variant
  per task (highest val macro F1, tie -> map on) as a PipelineModel under
  s3a://<bucket>/models/<task> with a JSON metadata file beside it.

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/ml/train.py
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Dict, List, Tuple

import mlflow
import pandas as pd
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import IndexToString, StringIndexer
from pyspark.sql import DataFrame, SparkSession, types as T

from common import build_spark, require_env

_ML_DIR = os.path.dirname(os.path.abspath(__file__))
if _ML_DIR not in sys.path:
    sys.path.insert(0, _ML_DIR)
from features import add_text_norm, build_feature_stages  # noqa: E402
from split import assign_video_splits  # noqa: E402

TASKS = (
    ("sentiment", "sentiment"),
    ("theme", "theme"),
)
FEATURE_DEFAULTS = {"num_features": 2 ** 18, "min_doc_freq": 2}
LR_DEFAULTS = {"max_iter": 100, "reg_param": 0.1, "elastic_net_param": 0.0}
DEFAULT_SEED = 42
DEFAULT_LABELS = "/opt/data/annotation_sample_v2_annotated.csv"
DEFAULT_MODELS_ROOT = None  # resolved from MINIO_BUCKET
EXPERIMENT = "trend-detection"
INPUT_SCHEMA = T.StructType(
    [
        T.StructField("comment_id", T.StringType()),
        T.StructField("video_id", T.StringType()),
        T.StructField("operator", T.StringType()),
        T.StructField("content_clean", T.StringType()),
        T.StructField("split", T.StringType()),
        T.StructField("is_human", T.BooleanType()),
        T.StructField("label", T.StringType()),
    ]
)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Train sentiment/theme LR models")
    p.add_argument("--labels", default=DEFAULT_LABELS)
    p.add_argument("--seed", type=int, default=DEFAULT_SEED)
    p.add_argument("--num-features", type=int, default=FEATURE_DEFAULTS["num_features"])
    p.add_argument("--min-doc-freq", type=int, default=FEATURE_DEFAULTS["min_doc_freq"])
    p.add_argument("--max-iter", type=int, default=LR_DEFAULTS["max_iter"])
    p.add_argument("--reg-param", type=float, default=LR_DEFAULTS["reg_param"])
    p.add_argument("--elastic-net-param", type=float, default=LR_DEFAULTS["elastic_net_param"])
    p.add_argument("--models-root", default=DEFAULT_MODELS_ROOT)
    return p.parse_args()


def load_labeled_pdf(path: str) -> pd.DataFrame:
    pdf = pd.read_csv(path, encoding="utf-8-sig", dtype=str, keep_default_na=False)
    required = ("comment_id", "video_id", "operator", "content_clean", "split_humain", "sentiment", "theme")
    missing = [c for c in required if c not in pdf.columns]
    if missing:
        raise ValueError(f"labels file missing columns: {missing}")
    for col in ("sentiment", "theme"):
        pdf[col] = pdf[col].str.strip()
    before = len(pdf)
    keep = (
        (pdf["sentiment"] != "")
        & (pdf["theme"] != "")
        & (pdf["sentiment"] != "incertain")
        & (pdf["theme"] != "incertain")
    )
    pdf = pdf[keep].copy()
    print(f"LABELED_ROWS read={before} kept={len(pdf)} dropped={before - len(pdf)}")
    return pdf


def to_spark(spark: SparkSession, pdf: pd.DataFrame, label_col: str) -> DataFrame:
    view = pd.DataFrame(
        {
            "comment_id": pdf["comment_id"],
            "video_id": pdf["video_id"],
            "operator": pdf["operator"],
            "content_clean": pdf["content_clean"],
            "split": pdf["split"],
            "is_human": pdf["split_humain"].str.strip().isin(["1", "1.0"]),
            "label": pdf[label_col],
        }
    )
    rows = [tuple(row) for row in view.itertuples(index=False, name=None)]
    return spark.createDataFrame(rows, schema=INPUT_SCHEMA).cache()


def classification_metrics(
    y_true: List[str], y_pred: List[str], classes: List[str]
) -> Dict:
    n = len(y_true)
    correct = sum(1 for t, p in zip(y_true, y_pred) if t == p)
    accuracy = correct / n if n else 0.0
    per_class: Dict[str, Dict[str, float]] = {}
    f1s: List[float] = []
    for cls in classes:
        tp = sum(1 for t, p in zip(y_true, y_pred) if t == cls and p == cls)
        fp = sum(1 for t, p in zip(y_true, y_pred) if t != cls and p == cls)
        fn = sum(1 for t, p in zip(y_true, y_pred) if t == cls and p != cls)
        support = sum(1 for t in y_true if t == cls)
        precision = tp / (tp + fp) if (tp + fp) else 0.0
        recall = tp / (tp + fn) if (tp + fn) else 0.0
        f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
        per_class[cls] = {
            "support": support,
            "precision": precision,
            "recall": recall,
            "f1": f1,
        }
        f1s.append(f1)
    confusion = {
        t: {p: sum(1 for yt, yp in zip(y_true, y_pred) if yt == t and yp == p) for p in classes}
        for t in classes
    }
    return {
        "n": n,
        "accuracy": accuracy,
        "macro_f1": sum(f1s) / len(classes) if classes else 0.0,
        "per_class": per_class,
        "confusion": confusion,
    }


def predict_labels(
    spark_model: PipelineModel, df: DataFrame, classes: List[str]
) -> pd.DataFrame:
    preds = spark_model.transform(df).select(
        "comment_id", "video_id", "split", "is_human", "label", "pred_idx"
    )
    pdf = preds.toPandas()
    pdf["pred"] = [classes[int(i)] for i in pdf["pred_idx"]]
    return pdf


def format_confusion(metrics: Dict, classes: List[str], title: str) -> List[str]:
    width = max(len(c) for c in classes)
    lines = [f"CONFUSION {title} true\\pred " + " ".join(f"{c:>{width}}" for c in classes)]
    for t in classes:
        row = " ".join(f"{metrics['confusion'][t][p]:>{width}d}" for p in classes)
        lines.append(f"CONFUSION {title} {t:>{width}} {row}")
    return lines


def write_json_hadoop(spark: SparkSession, uri: str, payload: Dict) -> None:
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(hconf)
    out = fs.create(path, True)
    try:
        out.write(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
    finally:
        out.close()


def log_variant(
    task: str,
    variant: str,
    use_map: bool,
    classes: List[str],
    metrics: Dict,
    human_metrics: Dict,
    split_rows: Dict[str, int],
    support: Dict[str, Dict[str, int]],
    majority_class: str,
    params: Dict,
    args: argparse.Namespace,
) -> str:
    with mlflow.start_run(run_name=f"{task}_{variant}") as run:
        mlflow.set_tags({"task": task, "variant": variant})
        flat_params = {
            "task": task,
            "variant": variant,
            "use_arabizi_map": str(use_map),
            "majority_class": majority_class,
            "num_features": str(args.num_features),
            "min_doc_freq": str(args.min_doc_freq),
            "seed": str(args.seed),
            **{k: str(v) for k, v in params.items()},
        }
        mlflow.log_params(flat_params)
        flat_metrics: Dict[str, float] = {
            "val_macro_f1": metrics["val"]["macro_f1"],
            "val_accuracy": metrics["val"]["accuracy"],
            "test_macro_f1": metrics["test"]["macro_f1"],
            "test_accuracy": metrics["test"]["accuracy"],
            "train_rows": split_rows["train"],
            "val_rows": split_rows["val"],
            "test_rows": split_rows["test"],
        }
        for split_name in ("val", "test"):
            for cls in classes:
                c = metrics[split_name]["per_class"][cls]
                flat_metrics[f"{split_name}_f1_{cls}"] = c["f1"]
                flat_metrics[f"{split_name}_support_{cls}"] = c["support"]
        if human_metrics["n"] > 0:
            flat_metrics["test_human_macro_f1"] = human_metrics["macro_f1"]
            flat_metrics["test_human_accuracy"] = human_metrics["accuracy"]
            flat_metrics["test_human_rows"] = human_metrics["n"]
        mlflow.log_metrics(flat_metrics)
        report = {
            "task": task,
            "variant": variant,
            "use_arabizi_map": use_map,
            "classes": classes,
            "majority_class": majority_class,
            "params": params,
            "split_rows": split_rows,
            "class_support": support,
            "val": metrics["val"],
            "test": metrics["test"],
            "test_human": human_metrics,
        }
        mlflow.log_dict(report, f"{task}_{variant}_report.json")
        return run.info.run_id


def main() -> None:
    args = parse_args()
    cfg = require_env(("MINIO_BUCKET",))
    bucket = cfg["MINIO_BUCKET"]
    models_root = args.models_root or f"s3a://{bucket}/models"

    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "file:///opt/mlruns")
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(EXPERIMENT)

    pdf = load_labeled_pdf(args.labels)
    pairs = list({
        (str(v), str(o) if str(o).strip() else "unknown")
        for v, o in zip(pdf["video_id"], pdf["operator"])
    })
    split_map = assign_video_splits(pairs, seed=args.seed)
    pdf["split"] = pdf["video_id"].map(split_map)
    if pdf["split"].isna().any():
        raise RuntimeError("some annotated videos have no split assignment")

    split_counts = pdf["split"].value_counts().to_dict()
    print(
        f"SPLIT_LABELED seed={args.seed} train_rows={int(split_counts.get('train', 0))} "
        f"val_rows={int(split_counts.get('val', 0))} test_rows={int(split_counts.get('test', 0))}"
    )

    spark = build_spark("train-sentiment-theme")
    spark.sparkContext.setLogLevel("WARN")

    for task, label_col in TASKS:
        classes = sorted(pdf[label_col].unique().tolist())
        support = {
            split: {
                cls: int(((pdf["split"] == split) & (pdf[label_col] == cls)).sum())
                for cls in classes
            }
            for split in ("train", "val", "test")
        }
        for split in ("train", "val", "test"):
            detail = " ".join(f"{cls}={support[split][cls]}" for cls in classes)
            total = int((pdf["split"] == split).sum())
            print(f"CLASS_SUPPORT task={task} split={split} total={total} {detail}")

        human_in_test = int(
            (
                pdf["split"].eq("test")
                & pdf["split_humain"].str.strip().isin(["1", "1.0"])
            ).sum()
        )
        if human_in_test == 0:
            print(f"HUMAN_SLICE task={task} rows_in_test=0 (no extra metric)")
        else:
            print(f"HUMAN_SLICE task={task} rows_in_test={human_in_test} (extra test metric)")

        print(f"RESULTS task={task} classes={classes}")
        full_df = to_spark(spark, pdf, label_col)
        train_df = full_df.filter(full_df["split"] == "train").cache()
        val_df = full_df.filter(full_df["split"] == "val").cache()
        test_df = full_df.filter(full_df["split"] == "test").cache()
        train_pdf = train_df.toPandas()
        train_labels = train_pdf["label"].tolist()
        majority_class = sorted(
            classes,
            key=lambda c: (-train_labels.count(c), c),
        )[0]
        split_rows = {"train": len(train_pdf), "val": val_df.count(), "test": test_df.count()}
        print(
            f"MAJORITY_CLASS task={task} class={majority_class} "
            f"train_count={train_labels.count(majority_class)}"
        )

        results: Dict[str, Dict] = {}
        for variant, use_map in (
            ("majority_baseline", False),
            ("arabizi_off", False),
            ("arabizi_on", True),
        ):
            if variant == "majority_baseline":
                metrics: Dict[str, Dict] = {}
                for split_name, part in (("val", val_df), ("test", test_df)):
                    part_pdf = part.select("comment_id", "label", "is_human").toPandas()
                    y_true = part_pdf["label"].tolist()
                    y_pred = [majority_class] * len(y_true)
                    metrics[split_name] = classification_metrics(y_true, y_pred, classes)
                test_pdf_part = test_df.select("comment_id", "label", "is_human").toPandas()
                human_mask = test_pdf_part["is_human"].astype(bool)
                human_metrics = classification_metrics(
                    test_pdf_part.loc[human_mask, "label"].tolist(),
                    [majority_class] * int(human_mask.sum()),
                    classes,
                )
                variant_params = {"model": "majority_class"}
                model = None
                test_preds_pdf = None
                test_normed = None
            else:
                normed = add_text_norm(full_df, use_arabizi_map=use_map).cache()
                n_train = normed.filter(normed["split"] == "train")
                n_val = normed.filter(normed["split"] == "val")
                n_test = normed.filter(normed["split"] == "test")
                stages = build_feature_stages(
                    num_features=args.num_features, min_doc_freq=args.min_doc_freq
                ) + [
                    StringIndexer(
                        inputCol="label",
                        outputCol="label_idx",
                        stringOrderType="alphabetAsc",
                        handleInvalid="error",
                    ),
                    LogisticRegression(
                        featuresCol="features",
                        labelCol="label_idx",
                        predictionCol="pred_idx",
                        family="multinomial",
                        maxIter=args.max_iter,
                        regParam=args.reg_param,
                        elasticNetParam=args.elastic_net_param,
                    ),
                ]
                print(f"FITTING task={task} variant={variant} train_rows={n_train.count()} stages={len(stages)}")
                model = Pipeline(stages=stages).fit(n_train)
                indexer = model.stages[-2]
                fitted_classes = list(indexer.labels)
                if fitted_classes != classes:
                    raise RuntimeError(f"class order mismatch: {fitted_classes} != {classes}")
                val_pdf_pred = predict_labels(model, n_val, classes)
                test_pdf_pred = predict_labels(model, n_test, classes)
                metrics = {
                    "val": classification_metrics(
                        val_pdf_pred["label"].tolist(), val_pdf_pred["pred"].tolist(), classes
                    ),
                    "test": classification_metrics(
                        test_pdf_pred["label"].tolist(), test_pdf_pred["pred"].tolist(), classes
                    ),
                }
                human_mask = test_pdf_pred["is_human"].astype(bool)
                human_metrics = classification_metrics(
                    test_pdf_pred.loc[human_mask, "label"].tolist(),
                    test_pdf_pred.loc[human_mask, "pred"].tolist(),
                    classes,
                )
                variant_params = {
                    "model": "logistic_regression",
                    "family": "multinomial",
                    "max_iter": args.max_iter,
                    "reg_param": args.reg_param,
                    "elastic_net_param": args.elastic_net_param,
                    "num_features": args.num_features,
                    "min_doc_freq": args.min_doc_freq,
                }
                test_preds_pdf = test_pdf_pred
                test_normed = n_test
                for split_name in ("val", "test"):
                    for cls in classes:
                        c = metrics[split_name]["per_class"][cls]
                        print(
                            f"PER_CLASS task={task} variant={variant} split={split_name} "
                            f"class={cls} support={c['support']} precision={c['precision']:.4f} "
                            f"recall={c['recall']:.4f} f1={c['f1']:.4f}"
                        )
                    for line in format_confusion(
                        metrics[split_name], classes, f"task={task} variant={variant} split={split_name}"
                    ):
                        print(line)

            human_str = (
                f"test_human_macro_f1={human_metrics['macro_f1']:.4f} "
                f"test_human_acc={human_metrics['accuracy']:.4f} test_human_n={human_metrics['n']}"
                if human_metrics["n"] > 0
                else "test_human_macro_f1=NA test_human_n=0"
            )
            print(
                f"RESULTS_ROW task={task} variant={variant} "
                f"val_macro_f1={metrics['val']['macro_f1']:.4f} val_acc={metrics['val']['accuracy']:.4f} "
                f"test_macro_f1={metrics['test']['macro_f1']:.4f} test_acc={metrics['test']['accuracy']:.4f} "
                f"{human_str}"
            )
            run_id = log_variant(
                task=task,
                variant=variant,
                use_map=use_map and variant != "majority_baseline",
                classes=classes,
                metrics=metrics,
                human_metrics=human_metrics,
                split_rows=split_rows,
                support=support,
                majority_class=majority_class,
                params=variant_params,
                args=args,
            )
            print(f"MLFLOW_RUN task={task} variant={variant} run_id={run_id}")
            results[variant] = {
                "variant": variant,
                "use_arabizi_map": use_map and variant != "majority_baseline",
                "metrics": metrics,
                "human": human_metrics,
                "model": model,
                "test_pred": test_preds_pdf,
                "test_normed": test_normed,
                "run_id": run_id,
            }

        off = results["arabizi_off"]
        on = results["arabizi_on"]
        best = on if on["metrics"]["val"]["macro_f1"] >= off["metrics"]["val"]["macro_f1"] else off
        model_path = f"{models_root}/{task}"
        meta_path = f"{models_root}/{task}_meta.json"
        best["model"].write().overwrite().save(model_path)

        meta = {
            "task": task,
            "label_col": label_col,
            "variant": best["variant"],
            "use_arabizi_map": best["use_arabizi_map"],
            "classes": classes,
            "num_features": args.num_features,
            "min_doc_freq": args.min_doc_freq,
            "max_iter": args.max_iter,
            "reg_param": args.reg_param,
            "elastic_net_param": args.elastic_net_param,
            "seed": args.seed,
            "majority_class": majority_class,
            "val_macro_f1": best["metrics"]["val"]["macro_f1"],
            "test_macro_f1": best["metrics"]["test"]["macro_f1"],
            "test_human_macro_f1": best["human"]["macro_f1"] if best["human"]["n"] > 0 else None,
            "mlflow_run_id": best["run_id"],
        }
        write_json_hadoop(spark, meta_path, meta)
        print(
            f"BEST task={task} variant={best['variant']} use_arabizi_map={best['use_arabizi_map']} "
            f"val_macro_f1={best['metrics']['val']['macro_f1']:.4f} "
            f"test_macro_f1={best['metrics']['test']['macro_f1']:.4f} "
            f"model_path={model_path} meta_path={meta_path}"
        )

        # Reload the saved PipelineModel and confirm its test predictions match.
        reloaded = PipelineModel.load(model_path)
        reloaded_test = predict_labels(reloaded, best["test_normed"], classes)
        left = reloaded_test.set_index("comment_id")["pred"].sort_index()
        right = best["test_pred"].set_index("comment_id")["pred"].sort_index()
        match = len(left) == len(right) and left.equals(right)
        print(
            f"SAVE_VERIFY task={task} reloaded_stages={len(reloaded.stages)} "
            f"test_rows={len(reloaded_test)} predictions_match={match}"
        )
        if not match:
            raise RuntimeError(f"reloaded model predictions differ for {task}")
        normed.unpersist()
        train_df.unpersist()
        val_df.unpersist()
        test_df.unpersist()
        full_df.unpersist()

    print(f"TRAIN_OK tasks={len(TASKS)} tracking_uri={tracking_uri} experiment={EXPERIMENT} models_root={models_root}")
    spark.stop()


if __name__ == "__main__":
    main()
