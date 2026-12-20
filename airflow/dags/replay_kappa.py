"""Manual full replay with GDPR erasure reapplication and Gold refresh."""
from __future__ import annotations

from datetime import datetime, timezone

from airflow import DAG

from pipeline_utils import DEFAULT_ARGS, spark_task

with DAG(
    dag_id="replay_kappa",
    description="Full replay.py rebuild -> score -> Gold -> Postgres",
    default_args=DEFAULT_ARGS,
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["trend-detection", "manual"],
) as replay_kappa:
    replay = spark_task("replay", "/opt/spark-apps/replay.py")
    score = spark_task("score", "/opt/ml/score.py")
    gold_build = spark_task("gold_build", "/opt/ml/gold_build.py")
    gold_to_postgres = spark_task(
        "gold_to_postgres", "/opt/ml/gold_to_postgres.py"
    )

    replay >> score >> gold_build >> gold_to_postgres
