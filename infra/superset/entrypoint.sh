#!/usr/bin/env bash
set -euo pipefail

: "${SUPERSET_SECRET_KEY:?SUPERSET_SECRET_KEY is required}"
: "${SUPERSET_DB_URI:?SUPERSET_DB_URI is required}"

echo "SUPERSET_BOOT db_upgrade"
superset db upgrade

echo "SUPERSET_BOOT init"
superset init

echo "SUPERSET_BOOT bootstrap"
python /app/pythonpath/superset_bootstrap.py

echo "SUPERSET_BOOT dashboard_bootstrap"
python /app/pythonpath/superset_dashboard_bootstrap.py

echo "SUPERSET_BOOT server_start"
exec /usr/bin/run-server.sh
