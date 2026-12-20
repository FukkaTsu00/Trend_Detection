"""Shared Spark session builder for the lakehouse jobs.

Secrets come from the container environment (docker-compose `env_file: .env`).
There are deliberately no hardcoded defaults for MinIO credentials: a missing
value fails fast instead of silently using a well-known password.
"""
from __future__ import annotations

import os
from typing import Dict

from pyspark.sql import SparkSession

REQUIRED_ENV = (
    "MINIO_ENDPOINT",
    "MINIO_ROOT_USER",
    "MINIO_ROOT_PASSWORD",
    "MINIO_BUCKET",
    "KAFKA_BOOTSTRAP_SERVERS",
)


def require_env(names=REQUIRED_ENV) -> Dict[str, str]:
    """Return required env vars or fail fast with one clear error."""
    missing = [name for name in names if not os.getenv(name)]
    if missing:
        raise RuntimeError("Missing required env var(s): " + ", ".join(missing))
    return {name: os.environ[name] for name in names}


UNLABELED_OPERATOR = "unlabeled"


def label_operator(df):
    """Map a missing operator onto a visible bucket.

    A null or blank operator used to disappear from Gold: the merge key is
    equality, which never matches null, and the old touched-key filter dropped
    those rows. `unknown` stays a real label; only missing values are filled.
    """
    from pyspark.sql import functions as F

    trimmed = F.trim(F.col("operator"))
    return df.withColumn(
        "operator",
        F.when(trimmed.isNull() | (trimmed == F.lit("")), F.lit(UNLABELED_OPERATOR)).otherwise(trimmed),
    )


def build_spark(app_name: str) -> SparkSession:
    cfg = require_env()
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", cfg["MINIO_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.access.key", cfg["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", cfg["MINIO_ROOT_PASSWORD"])
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
