from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from typing import Any, Iterable, Optional

from dotenv import load_dotenv

load_dotenv()

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
logger = logging.getLogger("ingestion")


def env(name: str, default: Optional[str] = None, required: bool = False) -> str:
    value = os.getenv(name, default)
    if required and (value is None or value == ""):
        raise RuntimeError(f"Missing required env var: {name}")
    return value  # type: ignore[return-value]


def hash_author(raw_author_id: Optional[str]) -> Optional[str]:
    """Salted SHA-256. Returns None when input is missing.
    Raw author identifiers must never be stored or logged."""
    if not raw_author_id:
        return None
    salt = env("PII_HASH_SALT", required=True)
    digest = hashlib.sha256(f"{salt}:{raw_author_id}".encode("utf-8")).hexdigest()
    return digest


def json_dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def pg_connect():
    import psycopg  # lazy import so generator-only runs don't require psycopg

    return psycopg.connect(
        host=env("POSTGRES_HOST", "localhost"),
        port=int(env("POSTGRES_PORT", "5432")),
        user=env("POSTGRES_USER", required=True),
        password=env("POSTGRES_PASSWORD", required=True),
        dbname=env("POSTGRES_DB", required=True),
        autocommit=True,
    )


UPSERT_COMMENT_SQL = """
INSERT INTO comments (
    comment_id, parent_id, video_id, operator, author_hash, content,
    published_at, collected_at, script, source, is_synthetic, batch_id
) VALUES (
    %(comment_id)s, %(parent_id)s, %(video_id)s, %(operator)s, %(author_hash)s, %(content)s,
    %(published_at)s, %(collected_at)s, %(script)s, %(source)s, %(is_synthetic)s, %(batch_id)s
)
ON CONFLICT (comment_id) DO UPDATE SET
    content = EXCLUDED.content,
    author_hash = COALESCE(EXCLUDED.author_hash, comments.author_hash),
    script = EXCLUDED.script,
    batch_id = EXCLUDED.batch_id
WHERE comments.content IS DISTINCT FROM EXCLUDED.content
   OR comments.author_hash IS DISTINCT FROM EXCLUDED.author_hash
   OR comments.script IS DISTINCT FROM EXCLUDED.script;
"""


def upsert_comments(rows: Iterable[dict]) -> tuple[int, int]:
    """Insert new rows; update only when content/author_hash/script changed.
    collected_at is preserved on updates. Returns (attempted, changed)."""
    rows = list(rows)
    if not rows:
        return (0, 0)
    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.executemany(UPSERT_COMMENT_SQL, rows)
            # executemany doesn't expose per-statement rowcount reliably across drivers;
            # return attempted count and let caller compute "new" via watermark/seen set.
            changed = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else len(rows)
    return (len(rows), changed)


def make_kafka_producer():
    from kafka import KafkaProducer  # lazy import

    # Host scripts use EXTERNAL bootstrap (localhost:9094); containers use kafka:9092.
    bootstrap = env("KAFKA_BOOTSTRAP_SERVERS_EXTERNAL", env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"))
    return KafkaProducer(
        bootstrap_servers=[s.strip() for s in bootstrap.split(",")],
        value_serializer=lambda v: json_dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=5,
        linger_ms=50,
        batch_size=32768,
        max_in_flight_requests_per_connection=5,
    )


def produce_events(producer, topic: str, events: Iterable[dict]) -> int:
    count = 0
    for event in events:
        producer.send(topic, key=event["comment_id"], value=event)
        count += 1
    producer.flush()
    return count


class RateLimiter:
    """Simple sleep-based rate limiter (events per second)."""

    def __init__(self, rate_per_sec: float):
        self.rate = max(rate_per_sec, 0.1)
        self.interval = 1.0 / self.rate
        self._next = time.perf_counter()

    def wait(self) -> None:
        now = time.perf_counter()
        if now < self._next:
            time.sleep(self._next - now)
        self._next = max(self._next + self.interval, time.perf_counter())
