"""Feature pipeline: normalized text -> word 1-2 grams + char 2-5 grams -> HashingTF -> IDF.

``add_text_norm`` adds the normalized text column (``text_norm``) using
ml/normalize.py; the Spark ML stages in ``build_feature_stages`` consume
``text_norm`` and produce a sparse ``features`` vector. ``train.py`` prepends
label indexing / appends its classifier to these stages so IDF is fit on the
training split only.

Run as a smoke check on all of Silver:
  spark-submit --master spark://spark-master:7077 /opt/ml/features.py
"""
from __future__ import annotations

import argparse
import os
import sys
from typing import List

from pyspark.ml import Pipeline, Transformer
from pyspark.ml.feature import HashingTF, IDF, NGram, SQLTransformer, Tokenizer
from pyspark.sql import DataFrame, functions as F, types as T

from common import build_spark, require_env

# Import the top-level module name so Python UDFs resolve on Spark workers too
# (``/opt/ml`` is on PYTHONPATH in the Spark image; the script dir is on
# sys.path when run with spark-submit).
_ML_DIR = os.path.dirname(os.path.abspath(__file__))
if _ML_DIR not in sys.path:
    sys.path.insert(0, _ML_DIR)
from normalize import normalize  # noqa: E402

DEFAULT_NUM_FEATURES = 2 ** 18
DEFAULT_MIN_DOC_FREQ = 2
TEXT_NORM_COL = "text_norm"

CHAR_TEXT_SQL = (
    "SELECT *, regexp_replace(text_norm, '(.)', '$1 ') AS char_text FROM __THIS__"
)
WORD_TERMS_SQL = (
    "SELECT *, concat(words, word_bigrams) AS word_terms FROM __THIS__"
)
TOKENS_SQL = (
    "SELECT *, concat(word_terms, char_ngrams_2, char_ngrams_3, "
    "char_ngrams_4, char_ngrams_5) AS tokens FROM __THIS__"
)


def _normalize_udf(use_arabizi_map: bool):
    return F.udf(lambda text: normalize(text or "", use_arabizi_map), T.StringType())


def add_text_norm(
    df: DataFrame,
    use_arabizi_map: bool = True,
    input_col: str = "content_clean",
    output_col: str = TEXT_NORM_COL,
) -> DataFrame:
    """Add the normalized text column (emojis kept, see ml/normalize.py)."""
    return df.withColumn(output_col, _normalize_udf(use_arabizi_map)(F.col(input_col)))


def build_feature_stages(
    num_features: int = DEFAULT_NUM_FEATURES,
    min_doc_freq: int = DEFAULT_MIN_DOC_FREQ,
) -> List[Transformer]:
    """Stages consuming ``text_norm`` and producing ``features``."""
    return [
        SQLTransformer(statement=CHAR_TEXT_SQL),
        Tokenizer(inputCol="text_norm", outputCol="words"),
        NGram(n=2, inputCol="words", outputCol="word_bigrams"),
        SQLTransformer(statement=WORD_TERMS_SQL),
        Tokenizer(inputCol="char_text", outputCol="chars"),
        NGram(n=2, inputCol="chars", outputCol="char_ngrams_2"),
        NGram(n=3, inputCol="chars", outputCol="char_ngrams_3"),
        NGram(n=4, inputCol="chars", outputCol="char_ngrams_4"),
        NGram(n=5, inputCol="chars", outputCol="char_ngrams_5"),
        SQLTransformer(statement=TOKENS_SQL),
        HashingTF(inputCol="tokens", outputCol="tf", numFeatures=num_features),
        IDF(inputCol="tf", outputCol="features", minDocFreq=min_doc_freq),
    ]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Feature pipeline smoke check on Silver")
    p.add_argument("--silver-path", default=None)
    p.add_argument("--num-features", type=int, default=DEFAULT_NUM_FEATURES)
    p.add_argument("--min-doc-freq", type=int, default=DEFAULT_MIN_DOC_FREQ)
    p.add_argument("--no-arabizi-map", action="store_true")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    cfg = require_env(("MINIO_BUCKET",))
    silver_path = args.silver_path or os.getenv(
        "SILVER_TABLE_PATH", f"s3a://{cfg['MINIO_BUCKET']}/silver/comments"
    )
    spark = build_spark("features-smoke")
    spark.sparkContext.setLogLevel("WARN")

    silver = spark.read.format("delta").load(silver_path)
    normed = add_text_norm(
        silver, use_arabizi_map=not args.no_arabizi_map
    ).cache()
    rows = normed.count()

    stages = build_feature_stages(
        num_features=args.num_features, min_doc_freq=args.min_doc_freq
    )
    model = Pipeline(stages=stages).fit(normed)
    features = model.transform(normed)

    nnz = F.udf(lambda v: int(v.numNonzeros()), T.IntegerType())
    stats = (
        features.select(nnz("features").alias("nnz"))
        .agg(
            F.min("nnz").alias("nnz_min"),
            F.avg("nnz").alias("nnz_mean"),
            F.max("nnz").alias("nnz_max"),
            F.sum(F.when(F.col("nnz") == 0, 1).otherwise(0)).alias("zero_rows"),
        )
        .collect()[0]
    )
    null_rows = features.filter(F.col("features").isNull()).count()
    print(
        f"FEATURES_OK rows={rows} dim={args.num_features} stages={len(stages)} "
        f"nnz_min={stats['nnz_min']} nnz_mean={stats['nnz_mean']:.1f} "
        f"nnz_max={stats['nnz_max']} zero_feature_rows={stats['zero_rows']} "
        f"null_feature_rows={null_rows} arabizi_map={not args.no_arabizi_map} "
        f"min_doc_freq={args.min_doc_freq}"
    )
    normed.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
