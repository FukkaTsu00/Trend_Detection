"""End-to-end trend detection pipeline.

Runs every 15 minutes in production (hourly while developing to save YouTube
quota). Bronze and Silver run in replay mode so each task consumes only new
Kafka/Delta data since its checkpoint.
"""
from __future__ import annotations

from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator

from pipeline_utils import DEFAULT_ARGS, poll_env, spark_task

with DAG(
    dag_id="trend_pipeline",
    description="Poll YouTube -> Bronze -> Silver -> score -> Gold -> Postgres -> GE",
    default_args=DEFAULT_ARGS,
    # Production schedule: every 15 minutes (matches the poll interval).
    schedule="*/15 * * * *",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["trend-detection"],
) as trend_pipeline:
    poll_youtube = BashOperator(
        task_id="poll_youtube",
        bash_command=(
            "cd /opt/project && "
            "python -m ingestion.youtube_collector --mode poll --once"
        ),
        env=poll_env(),
    )
    bronze = spark_task(
        "bronze", "/opt/spark-apps/bronze_stream.py", "--mode replay"
    )
    silver = spark_task(
        "silver", "/opt/spark-apps/silver_stream.py", "--mode replay"
    )
    score = spark_task("score", "/opt/ml/score.py")
    gold_build = spark_task("gold_build", "/opt/ml/gold_build.py")
    gold_to_postgres = spark_task(
        "gold_to_postgres", "/opt/ml/gold_to_postgres.py"
    )
    ge_check = spark_task("ge_check", "/opt/quality/run_ge.py")

    (
        poll_youtube
        >> bronze
        >> silver
        >> score
        >> gold_build
        >> gold_to_postgres
        >> ge_check
    )
