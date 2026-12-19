"""
Quick CDC smoke test:
1) insert a row into Postgres
2) poll Kafka topic for the matching comment_id
Run after: docker compose --profile core up -d, make topics, make connector
"""
from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone

from ingestion.common import env, hash_author, logger, pg_connect
from ingestion.schemas import CommentEvent, detect_script


def main() -> None:
    topic = env("KAFKA_TOPIC_RAW", "comments.raw")
    bootstrap = env("KAFKA_BOOTSTRAP_SERVERS_EXTERNAL", "localhost:9094")
    comment_id = f"cdc-test-{uuid.uuid4().hex[:10]}"
    content = "test cdc: panne internet a rabat"
    event = CommentEvent(
        comment_id=comment_id,
        parent_id=None,
        video_id="manual-test-video",
        operator="orange",
        author_hash=hash_author("test-author-1"),
        content=content,
        published_at=datetime.now(timezone.utc).isoformat(),
        collected_at=datetime.now(timezone.utc).isoformat(),
        script=detect_script(content),
        source="youtube",
        is_synthetic=False,
        batch_id="cdc-smoke",
    )
    event.validate()
    row = event.to_dict()

    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO comments (comment_id,parent_id,video_id,operator,author_hash,content,
                    published_at,collected_at,script,source,is_synthetic,batch_id)
                VALUES (%(comment_id)s,%(parent_id)s,%(video_id)s,%(operator)s,%(author_hash)s,%(content)s,
                    %(published_at)s,%(collected_at)s,%(script)s,%(source)s,%(is_synthetic)s,%(batch_id)s)
                """,
                row,
            )
    logger.info("inserted test row comment_id=%s", comment_id)

    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[s.strip() for s in bootstrap.split(",")],
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=15000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
    )
    logger.info("polling topic=%s for comment_id=%s ...", topic, comment_id)
    found = None
    found_key = None
    deadline = time.time() + 45
    while time.time() < deadline and found is None:
        batches = consumer.poll(timeout_ms=2000)
        for _, messages in batches.items():
            for msg in messages:
                val = msg.value or {}
                if val.get("comment_id") == comment_id:
                    found = val
                    found_key = msg.key
                    break
        if found is None:
            time.sleep(1)
    consumer.close()

    if not found:
        raise SystemExit(f"NOT FOUND in topic {topic}. Check connector status and that connector routes to this topic")
    logger.info("CDC OK. key=%s value=%s", found_key, json.dumps(found, ensure_ascii=False)[:500])
    print("CDC VERIFIED")
    print("key=" + str(found_key))
    print("value.comment_id=" + str(found.get("comment_id")))
    print("value.script=" + str(found.get("script")))
    print("value.__op=" + str(found.get("__op")))


if __name__ == "__main__":
    main()
