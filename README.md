# streaming-lakehouse

[![CI](https://github.com/DheerajRam12262/streaming-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/DheerajRam12262/streaming-lakehouse/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/)
[![Checked with mypy](https://img.shields.io/badge/mypy-strict-blue.svg)](https://mypy-lang.org/)
[![Ruff](https://img.shields.io/badge/lint-ruff-261230.svg)](https://github.com/astral-sh/ruff)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

> Most "data pipelines" are demoed once on clean data and quietly break on the second run.
> **streaming-lakehouse** ingests a high-volume event stream and processes it with
> **idempotent, incremental pipelines** into a medallion lakehouse — enforcing **data
> contracts** and **quality gates** that *fail the pipeline loudly* rather than letting bad
> data leak downstream.

The differentiator is the *hard parts* interviewers actually probe: **idempotency**
(replays/backfills don't duplicate rows), the **delivery guarantee** you can honestly claim,
**late / out-of-order** handling, **schema evolution under a contract**, and where you put
**data-quality gates** — all wired into orchestration with lineage.

> **Status:** 🚧 building the foundation — scaffold, data contracts, deterministic event
> generator, producer, and the bronze ingestion + idempotency proof are in place. Streaming
> silver, dbt gold/feature marts, Dagster orchestration, and perf tuning are next
> (see [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md)).

## Architecture (medallion lakehouse)

```
   deterministic event generator ──┐                 (replays NYC-TLC-style trip events,
                                    │                  injecting duplicates + late records
   batch backfill ────────────┐    │                  so the hard cases are always exercised)
                              ▼    ▼
                         Redpanda topic ──(JSON Schema data contract)──▶ DLQ on violation
                              │
                              ▼
                Spark Structured Streaming consumer        (idempotent foreachBatch MERGE
                              │                              by event_id + checkpointing)
                              ▼
      BRONZE  (raw, append/merge, partitioned)  ── Delta Lake on MinIO/S3
                              │  clean • conform • dedup • SCD2
                              ▼
      SILVER  (typed, conformed)  ──(Great Expectations gate: fail = stop)──▶
                              │  dbt models
                              ▼
      GOLD    (analytics marts + FEATURE MART)
                              │
                              ▼
      query: Trino / DuckDB        orchestration: Dagster (assets, sensors, freshness SLAs)
```

## Why these choices (1-line each — full rationale in [docs/DECISIONS.md](docs/DECISIONS.md))
- **Redpanda over Kafka** — Kafka API, no ZooKeeper, single binary: starts in seconds, light enough for CI and a laptop.
- **Spark Structured Streaming** — the idempotency / checkpoint / watermark story lives here; `foreachBatch` + Delta `MERGE` gives effectively-once.
- **Delta Lake** — ACID `MERGE`, time travel, and schema enforcement make idempotent upserts and contract breaks first-class.
- **dbt (DuckDB target)** — gold marts that build and test in CI with no warehouse or JVM.
- **Great Expectations** — declarative DQ suites between layers; a failed expectation **stops** the pipeline.
- **Dagster** — software-defined assets give lineage + freshness SLAs out of the box.

## The delivery guarantee (stated honestly)
True end-to-end *exactly-once* is rare. This platform provides **effectively-once**:
Structured Streaming **checkpoints** offsets, and each micro-batch performs a Delta **`MERGE`
on a stable `event_id`**, so a re-delivered or replayed event updates the existing row instead
of inserting a duplicate. The included test *proves* a replayed event produces **no** duplicate
downstream row. See [docs/DECISIONS.md](docs/DECISIONS.md#delivery-guarantee).

## Quick start

```bash
# 1. bring the platform up (Redpanda, MinIO, Spark, Trino, Dagster)
make up

# 2. backfill historical sample data into bronze, then start the live stream
make backfill
make stream            # producer -> Redpanda -> Spark -> bronze (Ctrl-C to stop)

# 3. build silver + gold (dbt) and open the query layer
make transform
make dbt

# end-to-end, deterministic, on sample data:
make repro
```

> **No Docker?** The pure-Python layer (contracts, generator, DQ expectations, gold logic +
> dbt-duckdb) still runs and is what CI gates on: `make install && make test && make dbt`.

## How data quality + lineage work
- **Contract at the edge** — every event is validated against [contracts/schemas/trip_event.v1.json](contracts/schemas/trip_event.v1.json) before bronze; violations are routed to a DLQ, never silently dropped.
- **Gates between layers** — Great Expectations suites run bronze→silver; a failed expectation raises and **halts** the asset, surfacing in Dagster.
- **Lineage + freshness** — Dagster models every layer as an asset with upstream/downstream edges and freshness SLAs.

## Repository layout
```
ingestion/   producer (replay) + consumer (Spark streaming) + batch backfill
transforms/  silver: clean / conform / dedup / SCD2 (PySpark)
dbt/         gold marts + feature mart + dbt tests + docs
quality/     Great Expectations suites + checkpoints
orchestration/ Dagster assets, jobs, schedules, sensors
contracts/   JSON Schema data contracts + evolution policy
src/streaming_lakehouse/  pure-Python core: contracts, generator, config, DQ, CLI
tests/       unit (no JVM) + integration (Spark / compose)
```

## Limitations (current)
- Streaming silver, dbt gold/feature marts, and Dagster orchestration are scaffolded but not yet
  complete — tracked in [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md).
- "Effectively-once," not exactly-once (see above).
- Ships with a tiny deterministic **synthetic** trip dataset; `scripts/download_tlc.py` pulls the
  real NYC TLC data for the volume/perf story. Raw data is never committed.

## License
[MIT](LICENSE)
