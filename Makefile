# Trend Detection - local workflow (Alaaeddine scope)
# Usage: make up | make topics | make connector | make synth | ...
SHELL := /bin/bash
include .env
export

PY := python
DC := docker compose
MODE ?= replay

.PHONY: help up up-ui up-spark down logs ps topics connector connector-status connector-delete \
        backfill poll synth synth-burst synth-spike build-spark bronze silver gold erasure reapply-erasure ge replay clean-checkpoints verify-cdc

help:
	@echo "Targets: up up-ui up-spark build-spark down logs ps topics connector connector-status backfill poll synth synth-burst synth-spike bronze silver gold erasure reapply-erasure ge replay verify-cdc"

up:
	$(DC) --profile core up -d
	@echo "MinIO: http://localhost:9001  |  Connect: http://localhost:8083"

up-ui:
	$(DC) --profile core --profile ui up -d
	@echo "Kafka UI: http://localhost:8080  |  MinIO: http://localhost:9001"

up-spark:
	$(DC) --profile core --profile spark up -d
	@echo "Spark: http://localhost:8081"

down:
	$(DC) --profile core --profile ui --profile spark down

logs:
	$(DC) --profile core --profile ui --profile spark logs -f --tail=200

ps:
	$(DC) --profile core --profile ui --profile spark ps

topics:
	$(DC) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $(KAFKA_TOPIC_RAW) --partitions 6 --replication-factor 1 --config retention.ms=-1 --config retention.bytes=$(KAFKA_RETENTION_BYTES) --config compression.type=lz4
	$(DC) exec kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --entity-type topics --entity-name $(KAFKA_TOPIC_RAW) --alter --add-config retention.bytes=$(KAFKA_RETENTION_BYTES)
	$(DC) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic $(KAFKA_TOPIC_RAW)

connector:
	$(PY) -m scripts.render_connector --out infra/connect/debezium-postgres.generated.json
	curl -s -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @infra/connect/debezium-postgres.generated.json | $(PY) -m json.tool

connector-status:
	curl -s http://localhost:8083/connectors/pg-comments-connector/status | $(PY) -m json.tool

connector-delete:
	curl -s -X DELETE http://localhost:8083/connectors/pg-comments-connector

backfill:
	$(PY) -m ingestion.youtube_collector --mode backfill

poll:
	$(PY) -m ingestion.youtube_collector --mode poll --interval-minutes 15

synth:
	$(PY) -m ingestion.synthetic_generator --rate $(SYNTH_RATE) --total $(SYNTH_TOTAL)

synth-burst:
	$(PY) -m ingestion.synthetic_generator --rate 1000 --total 10000 --log-every 1000

synth-spike:
	$(PY) -m ingestion.synthetic_generator --rate 1000 --total 15000 --realtime --spike --spike-operator orange --spike-duration-seconds 120 --log-every 1000

verify-cdc:
	$(PY) -m scripts.verify_cdc

# Spark image bakes the Delta/Kafka/S3A jars and great_expectations; no --packages.
SPARK_SUBMIT = $(DC) exec spark-master /opt/spark/bin/spark-submit --master $(SPARK_MASTER)

build-spark:
	$(DC) --profile spark build spark-master spark-worker

bronze:
	$(SPARK_SUBMIT) /opt/spark-apps/bronze_stream.py --mode $(MODE)

silver:
	$(SPARK_SUBMIT) /opt/spark-apps/silver_stream.py --mode $(MODE)

gold:
	$(SPARK_SUBMIT) /opt/spark-apps/gold_stream.py --mode $(MODE)

erasure:
	$(SPARK_SUBMIT) /opt/spark-apps/erasure_admin.py --author-hash $(AUTHOR_HASH) --reason $(REASON)

reapply-erasure:
	$(SPARK_SUBMIT) /opt/spark-apps/erasure_admin.py --apply-only $(if $(SKIP_GOLD),--skip-gold,)

ge:
	$(DC) exec spark-master /opt/spark/bin/spark-submit --master $(SPARK_MASTER) /opt/quality/run_ge.py

replay:
	$(SPARK_SUBMIT) /opt/spark-apps/replay.py

clean-checkpoints:
	$(DC) exec minio mc rm --recursive --force local/$(MINIO_BUCKET)/checkpoints/ || true
