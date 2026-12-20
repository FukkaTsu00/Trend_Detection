"""Superset configuration for the Trend Detection stack.

Loaded automatically because /app/pythonpath is on PYTHONPATH.
Metadata (users, dashboards, charts, datasets) is stored in the dedicated
Postgres database "superset"; analytics data stays in "trenddb".
"""
from __future__ import annotations

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DB_URI"]
SQLALCHEMY_TRACK_MODIFICATIONS = False

# Keep the local stack simple: no async queries / Celery / Redis.
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
}
