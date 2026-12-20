"""Shared helpers for the trend-detection Airflow DAGs."""
from __future__ import annotations

import os
from datetime import timedelta

from airflow.operators.bash import BashOperator

SPARK_SUBMIT = (
    "docker exec td-spark-master /opt/spark/bin/spark-submit "
    "--master spark://spark-master:7077"
)

DEFAULT_ARGS = {
    "owner": "trend-detection",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def base_env(extra: dict | None = None) -> dict:
    """Minimal task environment; never includes YOUTUBE_API_KEY by default."""
    env = {
        "PATH": os.environ.get(
            "PATH", "/usr/local/bin:/usr/local/sbin:/usr/bin:/bin"
        ),
        "HOME": os.environ.get("HOME", "/home/airflow"),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "PYTHONIOENCODING": "utf-8",
    }
    if extra:
        env.update(extra)
    return env


def poll_env() -> dict:
    """Environment for poll_youtube only (includes YOUTUBE_API_KEY)."""
    return base_env(
        {
            "PYTHONPATH": "/opt/project",
            "PYTHONUNBUFFERED": "1",
            "YOUTUBE_API_KEY": os.environ["YOUTUBE_API_KEY"],
            "POSTGRES_HOST": os.environ.get("POSTGRES_HOST", "postgres"),
            "POSTGRES_PORT": os.environ.get("POSTGRES_PORT", "5432"),
            "POSTGRES_USER": os.environ["POSTGRES_USER"],
            "POSTGRES_PASSWORD": os.environ["POSTGRES_PASSWORD"],
            "POSTGRES_DB": os.environ["POSTGRES_DB"],
            "PII_HASH_SALT": os.environ["PII_HASH_SALT"],
            "LOG_LEVEL": os.environ.get("LOG_LEVEL", "INFO"),
        }
    )


def spark_task(task_id: str, script: str, args: str = "") -> BashOperator:
    cmd = f"{SPARK_SUBMIT} {script}"
    if args:
        cmd = f"{cmd} {args}"
    return BashOperator(
        task_id=task_id,
        bash_command=cmd,
        env=base_env(),
    )
