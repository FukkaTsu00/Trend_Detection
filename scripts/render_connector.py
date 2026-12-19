"""
Render Debezium connector config from environment variables.
No secrets are hardcoded in the committed template.

Usage:
  python -m scripts.render_connector --out infra/connect/debezium-postgres.generated.json
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from ingestion.common import env

TEMPLATE_PATH = Path("infra/connect/debezium-postgres.template.json")


def render() -> dict:
    # Connector runs inside Docker network -> use INTERNAL host/port.
    return {
        "name": "pg-comments-connector",
        "config": {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "plugin.name": "pgoutput",
            "database.hostname": env("POSTGRES_HOST_INTERNAL", "postgres"),
            "database.port": env("POSTGRES_PORT_INTERNAL", "5432"),
            "database.user": env("POSTGRES_USER", required=True),
            "database.password": env("POSTGRES_PASSWORD", required=True),
            "database.dbname": env("POSTGRES_DB", required=True),
            "topic.prefix": "dbserver",
            "table.include.list": "public.comments",
            "publication.name": "dbz_publication",
            "slot.name": "dbz_comments_slot",
            "snapshot.mode": "initial",
            "tombstones.on.delete": "false",
            "decimal.handling.mode": "string",
            "time.precision.mode": "adaptive_time_microseconds",

            # Key: extract comment_id as plain string (matches generator keys)
            "key.converter": "org.apache.kafka.connect.storage.StringConverter",
            "key.converter.schemas.enable": "false",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "false",

            # Transforms: unwrap envelope, extract key, route to single raw topic
            "transforms": "unwrap,extractKey,route",
            "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
            "transforms.unwrap.drop.tombstones": "true",
            "transforms.unwrap.delete.handling.mode": "rewrite",
            "transforms.unwrap.add.fields": "op,source.ts_ms,source.db,source.table",

            "transforms.extractKey.type": "org.apache.kafka.connect.transforms.ExtractField$Key",
            "transforms.extractKey.field": "comment_id",

            "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.route.regex": "dbserver\\.public\\.comments",
            "transforms.route.replacement": env("KAFKA_TOPIC_RAW", "comments.raw"),
        },
    }


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="infra/connect/debezium-postgres.generated.json")
    args = p.parse_args()
    cfg = render()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(cfg, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"rendered -> {out}")


if __name__ == "__main__":
    main()
