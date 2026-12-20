#!/usr/bin/env bash
set -euo pipefail

export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
: "${AIRFLOW_ADMIN_USERNAME:?AIRFLOW_ADMIN_USERNAME is required}"
: "${AIRFLOW_ADMIN_PASSWORD:?AIRFLOW_ADMIN_PASSWORD is required}"
: "${AIRFLOW_ADMIN_EMAIL:?AIRFLOW_ADMIN_EMAIL is required}"

echo "AIRFLOW_BOOT db_init"
airflow db init

python - <<'PY'
import os

from airflow.utils.cli_app_builder import get_application_builder

username = os.environ["AIRFLOW_ADMIN_USERNAME"]
password = os.environ["AIRFLOW_ADMIN_PASSWORD"]
email = os.environ["AIRFLOW_ADMIN_EMAIL"]
with get_application_builder() as appbuilder:
    user = appbuilder.sm.find_user(username)
    if user is not None:
        print(f"AIRFLOW_BOOT admin_exists username={username}")
    else:
        role = appbuilder.sm.find_role("Admin")
        appbuilder.sm.add_user(
            username, "Admin", "User", email, role, password
        )
        print(f"AIRFLOW_BOOT admin_create username={username}")
PY

echo "AIRFLOW_BOOT standalone_start"
exec airflow standalone
