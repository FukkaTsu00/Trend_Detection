"""Sync Gold Delta tables to PostgreSQL schema ``analytics`` via JDBC.

Reads s3a://<bucket>/gold/{operator_hourly,cube_trends,spikes} and writes them
to PostgreSQL tables analytics.{operator_hourly,cube_trends,spikes} using
Spark JDBC overwrite with ``truncate=true`` so existing table definitions are
preserved. Ensures the schema, tables and view analytics.negative_share_hourly
exist first. Verifies Delta vs PostgreSQL row counts and the view invariants.

Run inside spark-master:
  spark-submit --master spark://spark-master:7077 /opt/ml/gold_to_postgres.py
"""
from __future__ import annotations

import argparse
import os
from typing import Dict, List

from pyspark.sql import DataFrame, SparkSession

from common import build_spark, require_env

DLT_TABLES = ("operator_hourly", "cube_trends", "spikes")

TABLE_COLUMNS: Dict[str, List[str]] = {
    "operator_hourly": [
        "operator",
        "hour_bucket",
        "comment_count",
        "synthetic_count",
        "real_count",
        "distinct_videos",
        "avg_content_length",
        "sentiment_label",
        "theme_label",
        "gold_processed_ts",
    ],
    "cube_trends": ["operator", "theme", "sentiment", "hour", "comment_count"],
    "spikes": [
        "operator",
        "hour_bucket",
        "negative_count",
        "baseline_hours",
        "baseline_mean",
        "baseline_std",
        "z_score",
        "gold_processed_ts",
    ],
}

DDL_STATEMENTS = [
    "CREATE SCHEMA IF NOT EXISTS analytics",
    """
    CREATE TABLE IF NOT EXISTS analytics.operator_hourly (
        operator text,
        hour_bucket timestamp,
        comment_count bigint,
        synthetic_count bigint,
        real_count bigint,
        distinct_videos bigint,
        avg_content_length double precision,
        sentiment_label text,
        theme_label text,
        gold_processed_ts timestamp
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS analytics.cube_trends (
        operator text,
        theme text,
        sentiment text,
        hour text,
        comment_count bigint
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS analytics.spikes (
        operator text,
        hour_bucket timestamp,
        negative_count bigint,
        baseline_hours bigint,
        baseline_mean double precision,
        baseline_std double precision,
        z_score double precision,
        gold_processed_ts timestamp
    )
    """,
    """
    CREATE OR REPLACE VIEW analytics.negative_share_hourly AS
    WITH totals AS (
        SELECT
            operator,
            hour::timestamp AS hour_bucket,
            MAX(comment_count) FILTER (WHERE sentiment = 'negatif') AS negatif_count,
            MAX(comment_count) FILTER (WHERE sentiment = 'ALL') AS total_count
        FROM analytics.cube_trends
        WHERE operator <> 'ALL'
          AND theme = 'ALL'
          AND hour <> 'ALL'
          AND sentiment IN ('negatif', 'ALL')
        GROUP BY operator, hour
    )
    SELECT
        operator,
        hour_bucket,
        COALESCE(negatif_count, 0)::bigint AS negatif_count,
        COALESCE(total_count, 0)::bigint AS total_count,
        CASE
            WHEN COALESCE(total_count, 0) > 0
                THEN COALESCE(negatif_count, 0)::double precision
                     / total_count::double precision
            ELSE 0::double precision
        END AS negative_share
    FROM totals
    """,
]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Sync Gold Delta tables to PostgreSQL analytics")
    p.add_argument("--gold-root", default=None)
    return p.parse_args()


def execute_ddl(spark: SparkSession, jdbc_url: str, user: str, password: str) -> None:
    jvm = spark._jvm
    jvm.java.lang.Class.forName("org.postgresql.Driver")
    props = jvm.java.util.Properties()
    props.setProperty("user", user)
    props.setProperty("password", password)
    conn = jvm.java.sql.DriverManager.getConnection(jdbc_url, props)
    try:
        stmt = conn.createStatement()
        try:
            for sql in DDL_STATEMENTS:
                stmt.execute(sql)
        finally:
            stmt.close()
    finally:
        conn.close()
    print(
        "DDL_OK schema=analytics tables=operator_hourly,cube_trends,spikes "
        "view=negative_share_hourly"
    )


def jdbc_base(df_or_reader, jdbc_url: str, user: str, password: str):
    return (
        df_or_reader.format("jdbc")
        .option("url", jdbc_url)
        .option("driver", "org.postgresql.Driver")
        .option("user", user)
        .option("password", password)
    )


def jdbc_scalar(
    spark: SparkSession,
    jdbc_url: str,
    user: str,
    password: str,
    query_alias: str,
) -> Dict[str, object]:
    reader = jdbc_base(spark.read, jdbc_url, user, password).option("dbtable", query_alias)
    return reader.load().collect()[0].asDict()


def write_table(
    df: DataFrame,
    table_name: str,
    jdbc_url: str,
    user: str,
    password: str,
) -> None:
    (
        jdbc_base(df.write, jdbc_url, user, password)
        .option("dbtable", f"analytics.{table_name}")
        .option("batchsize", "5000")
        .option("truncate", "true")
        .mode("overwrite")
        .save()
    )


def main() -> None:
    args = parse_args()
    cfg = require_env(("MINIO_BUCKET", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"))
    bucket = cfg["MINIO_BUCKET"]
    user = cfg["POSTGRES_USER"]
    password = cfg["POSTGRES_PASSWORD"]
    dbname = cfg["POSTGRES_DB"]
    host = os.getenv("POSTGRES_HOST_INTERNAL") or "postgres"
    port = os.getenv("POSTGRES_PORT_INTERNAL") or "5432"
    gold_root = args.gold_root or f"s3a://{bucket}/gold"
    jdbc_url = f"jdbc:postgresql://{host}:{port}/{dbname}"

    spark = build_spark("gold-to-postgres")
    spark.sparkContext.setLogLevel("WARN")
    print(
        f"GOLD_TO_POSTGRES_START gold_root={gold_root} "
        f"jdbc=jdbc:postgresql://{host}:{port}/{dbname} schema=analytics"
    )

    execute_ddl(spark, jdbc_url, user, password)

    delta_counts: Dict[str, int] = {}
    for table_name in DLT_TABLES:
        delta_path = f"{gold_root}/{table_name}"
        df = spark.read.format("delta").load(delta_path)
        missing = [c for c in TABLE_COLUMNS[table_name] if c not in df.columns]
        if missing:
            raise RuntimeError(f"{delta_path} missing columns: {missing}")
        df = df.select(*TABLE_COLUMNS[table_name])
        delta_count = df.count()
        delta_counts[table_name] = delta_count
        write_table(df, table_name, jdbc_url, user, password)
        pg_count = int(
            jdbc_scalar(
                spark,
                jdbc_url,
                user,
                password,
                f"(SELECT COUNT(*)::bigint AS n FROM analytics.{table_name}) AS t",
            )["n"]
        )
        match = pg_count == delta_count
        print(
            f"SYNC_TABLE table=analytics.{table_name} delta_rows={delta_count} "
            f"pg_rows={pg_count} match={match}"
        )
        if not match:
            raise RuntimeError(
                f"row count mismatch for analytics.{table_name}: "
                f"delta={delta_count} postgres={pg_count}"
            )

    view_stats = jdbc_scalar(
        spark,
        jdbc_url,
        user,
        password,
        """(SELECT
                COUNT(*)::bigint AS rows,
                COALESCE(MIN(negative_share), 0)::double precision AS min_share,
                COALESCE(MAX(negative_share), 0)::double precision AS max_share,
                COALESCE(SUM(negatif_count), 0)::bigint AS negatif_total,
                COALESCE(SUM(total_count), 0)::bigint AS total_count,
                SUM(CASE
                    WHEN negative_share IS NULL
                      OR negative_share < 0
                      OR negative_share > 1
                    THEN 1 ELSE 0 END)::bigint AS out_of_range
            FROM analytics.negative_share_hourly) AS view_stats""",
    )
    hourly_stats = jdbc_scalar(
        spark,
        jdbc_url,
        user,
        password,
        """(SELECT
                COUNT(*)::bigint AS rows,
                COALESCE(SUM(comment_count), 0)::bigint AS total_count
            FROM analytics.operator_hourly) AS hourly_stats""",
    )
    view_rows = int(view_stats["rows"])
    min_share = float(view_stats["min_share"])
    max_share = float(view_stats["max_share"])
    out_of_range = int(view_stats["out_of_range"])
    view_neg_total = int(view_stats["negatif_total"])
    view_total = int(view_stats["total_count"])
    hourly_rows = int(hourly_stats["rows"])
    hourly_total = int(hourly_stats["total_count"])

    cube_neg_expected = int(
        jdbc_scalar(
            spark,
            jdbc_url,
            user,
            password,
            """(SELECT COALESCE(SUM(comment_count), 0)::bigint AS n
                FROM analytics.cube_trends
                WHERE operator <> 'ALL'
                  AND theme = 'ALL'
                  AND sentiment = 'negatif'
                  AND hour <> 'ALL') AS cube_neg""",
        )["n"]
    )

    print(
        f"VIEW_STATS view=analytics.negative_share_hourly rows={view_rows} "
        f"min_share={min_share:.6f} max_share={max_share:.6f} "
        f"negatif_total={view_neg_total} total_count={view_total} "
        f"out_of_range={out_of_range}"
    )

    if out_of_range != 0:
        raise RuntimeError(f"negative_share_hourly has {out_of_range} invalid shares")
    if view_rows != hourly_rows:
        raise RuntimeError(
            f"negative_share_hourly row count {view_rows} != operator_hourly {hourly_rows}"
        )
    if view_total != hourly_total:
        raise RuntimeError(
            f"negative_share_hourly total_count {view_total} != operator_hourly {hourly_total}"
        )
    if view_neg_total != cube_neg_expected:
        raise RuntimeError(
            f"negative_share_hourly negatif_total {view_neg_total} "
            f"!= cube negatif total {cube_neg_expected}"
        )

    print(
        f"GOLD_TO_POSTGRES_OK tables=3 operator_hourly={delta_counts['operator_hourly']} "
        f"cube_trends={delta_counts['cube_trends']} spikes={delta_counts['spikes']} "
        f"view_rows={view_rows} shares_in_range=True"
    )
    spark.stop()


if __name__ == "__main__":
    main()
