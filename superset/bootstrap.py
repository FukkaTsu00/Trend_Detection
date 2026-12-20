"""Idempotent Superset bootstrap.

Runs after `superset db upgrade` and `superset init`:
1. create the admin user from environment variables if missing;
2. register/refresh the trenddb analytics connection;
3. register/sync the analytics datasets under the `analytics` schema.

Safe to run on every container start; existing objects are reused.
"""
from __future__ import annotations

import os
import sys

ANALYTICS_SCHEMA = "analytics"
ANALYTICS_TABLES = (
    "operator_hourly",
    "cube_trends",
    "spikes",
    "negative_share_hourly",
)


def main() -> int:
    username = os.environ["SUPERSET_ADMIN_USERNAME"]
    password = os.environ["SUPERSET_ADMIN_PASSWORD"]
    email = os.environ["SUPERSET_ADMIN_EMAIL"]
    trends_db_name = os.environ.get("SUPERSET_TRENDS_DB_NAME", "trend_analytics")
    trends_uri = os.environ["SUPERSET_TRENDS_URI"]

    from superset.app import create_app

    app = create_app()
    with app.app_context():
        from superset import db, security_manager
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.core import Database

        user = security_manager.find_user(username=username)
        if user is None:
            role = security_manager.find_role("Admin")
            security_manager.add_user(
                username, "Superset", "Admin", email, role, password
            )
            print(f"SUPERSET_BOOT admin_create username={username}")
        else:
            print(f"SUPERSET_BOOT admin_exists username={username}")

        database = (
            db.session.query(Database)
            .filter_by(database_name=trends_db_name)
            .one_or_none()
        )
        if database is None:
            database = Database(
                database_name=trends_db_name,
                expose_in_sqllab=True,
            )
            database.set_sqlalchemy_uri(trends_uri)
            db.session.add(database)
            db.session.commit()
            print(f"SUPERSET_BOOT database_create name={trends_db_name}")
        else:
            database.set_sqlalchemy_uri(trends_uri)
            database.expose_in_sqllab = True
            db.session.commit()
            print(f"SUPERSET_BOOT database_exists name={trends_db_name}")

        for table_name in ANALYTICS_TABLES:
            table = (
                db.session.query(SqlaTable)
                .filter_by(
                    table_name=table_name,
                    schema=ANALYTICS_SCHEMA,
                    database_id=database.id,
                )
                .one_or_none()
            )
            created = table is None
            if created:
                table = SqlaTable(
                    table_name=table_name,
                    schema=ANALYTICS_SCHEMA,
                    database=database,
                )
                db.session.add(table)
                db.session.commit()
            table.fetch_metadata(commit=True)
            print(
                f"SUPERSET_BOOT dataset_{'create' if created else 'sync'} "
                f"schema={ANALYTICS_SCHEMA} table={table_name} "
                f"columns={len(table.columns)}"
            )

    print("SUPERSET_BOOT_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
