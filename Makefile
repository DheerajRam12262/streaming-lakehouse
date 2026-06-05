# streaming-lakehouse — operator entrypoints.
# Spark jobs run inside the `jobs` container via spark-submit so the Kafka + Delta
# connector jars are attached consistently. Pure-Python targets (test/lint/type/dbt)
# run on the host venv and are what CI gates on.

SHELL := /bin/bash
COMPOSE := docker compose
EXEC := $(COMPOSE) exec -T jobs

# Connector jars — versions pinned to match the spark/delta extras in pyproject.
SPARK_PKGS := io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
SUBMIT := $(EXEC) spark-submit --packages $(SPARK_PKGS)

# Deterministic replay knobs (overridable: `make produce COUNT=20000`).
COUNT ?= 5000
SEED ?= 42
TOPIC ?= trips.raw.v1

.DEFAULT_GOAL := help
.PHONY: help install up down logs ps create-topic backfill produce consume \
        transform dbt repro verify-idempotency test test-spark lint fmt type sqlfluff clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
	  | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

install: ## Install the pure-Python core + dev/dbt extras into a local venv
	python -m venv .venv
	. .venv/bin/activate && pip install -U pip && pip install -e ".[dev,dbt]"

up: ## Start the platform (redpanda, console, minio+bucket, trino, jobs)
	$(COMPOSE) up -d --wait redpanda console minio createbuckets trino jobs

down: ## Stop the platform and remove volumes
	$(COMPOSE) down -v

logs: ## Tail logs for all services
	$(COMPOSE) logs -f --tail=100

ps: ## Show service status
	$(COMPOSE) ps

create-topic: ## Create the trips topic (idempotent)
	$(COMPOSE) exec -T redpanda rpk topic create $(TOPIC) -p 6 -r 1 || true
	$(COMPOSE) exec -T redpanda rpk topic create trips.dlq.v1 -p 1 -r 1 || true

backfill: ## Batch-backfill the sample fixture into BRONZE (Delta), idempotent
	$(SUBMIT) ingestion/backfill/run.py --source data/fixtures/trips_sample.parquet

produce: ## Replay COUNT deterministic events into Kafka (dupes + late records injected)
	$(EXEC) python -m ingestion.producer.run --count $(COUNT) --seed $(SEED) --topic $(TOPIC)

consume: ## Stream Kafka -> BRONZE, draining all available data then exiting (--once)
	$(SUBMIT) ingestion/consumer/run.py --once

transform: ## BRONZE -> SILVER (clean/conform/dedup/SCD2) with a DQ gate
	$(SUBMIT) transforms/silver/run.py

dbt: ## Build + test the GOLD marts and feature mart (dbt-duckdb; runs in CI)
	cd dbt && dbt build --profiles-dir . --target duckdb

repro: ## Deterministic end-to-end on sample data (requires the stack to be up)
	$(MAKE) up
	$(MAKE) create-topic
	$(MAKE) backfill
	$(MAKE) produce COUNT=$(COUNT) SEED=$(SEED)
	$(MAKE) consume
	$(MAKE) verify-idempotency
	@echo "✅ repro complete: bronze populated, idempotency verified"

verify-idempotency: ## Re-produce + re-consume the SAME events; assert bronze row count is unchanged
	$(SUBMIT) tests/integration/verify_idempotency.py --count $(COUNT) --seed $(SEED)

# ---- Pure-Python quality gate (no JVM / no Docker) ----
test: ## Run the unit test suite (excludes @spark / @integration)
	pytest -m "not spark and not integration"

test-spark: ## Run Spark tests (needs a local JVM + the [spark] extra)
	pytest -m spark

lint: ## ruff lint
	ruff check src tests ingestion transforms orchestration

fmt: ## ruff format
	ruff format src tests ingestion transforms orchestration

type: ## mypy --strict
	mypy

sqlfluff: ## Lint dbt SQL
	sqlfluff lint dbt/models

clean: ## Remove caches and local lake/warehouse artifacts
	rm -rf .pytest_cache .ruff_cache .mypy_cache .coverage htmlcov \
	       data/lake data/warehouse data/checkpoints dbt/target dbt/logs
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
