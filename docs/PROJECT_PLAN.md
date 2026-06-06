# Project plan & status

Build phases from CLAUDE.md, with what's **done** vs **next**. Each phase ships working, tested code.

## Status legend
✅ done & tested · 🟡 partial/scaffolded · ⬜ not started

| Phase | Scope | Status |
|---|---|---|
| 0 | Scaffold + docker-compose (Redpanda, MinIO, Spark jobs, Trino) + config + CI | ✅ |
| 1 | Batch backfill → **bronze** (Delta), counts/partitions verified | ✅ |
| 2 | Streaming producer → Kafka → consumer → bronze, **idempotent** + checkpointed | ✅ |
| 3 | **Silver** transforms (clean/conform/dedup/SCD2) + Great Expectations gates | ⬜ |
| 4 | **dbt gold** marts + feature mart + dbt tests + dbt docs | 🟡 (marts + feature mart + tests done; reads fixture, not silver yet) |
| 5 | Orchestration: Dagster assets/jobs/schedules/sensors + freshness SLAs | ⬜ (service stubbed behind a compose profile) |
| 6 | Query layer + 1–2 dashboards/notebooks; Trino Delta catalog + Hive metastore | 🟡 (Trino up with tpch; Delta catalog + HMS pending) |
| 7 | Perf tuning (partition/compaction/Z-ORDER), contracts, lineage, perf before/after | ⬜ |

## What runs and is proven today
- **Contracts:** JSON Schema + typed model + validator + a backward-compatibility checker, all
  unit-tested. `format: date-time` is genuinely enforced.
- **Generator:** deterministic; injects duplicates, late/out-of-order, and DLQ-bound bad records.
- **Producer:** broker-free message core (unit-tested) + an idempotent Kafka replay CLI.
- **Bronze:** decode → vectorized contract gate → idempotent Delta `MERGE`; a Spark test proves
  replay yields **no duplicate rows** and bad records land in the **DLQ**, not bronze.
- **Gold:** dbt marts + ML feature mart + 15 dbt tests, green via `dbt build` (DuckDB) in CI.
- **CI:** ruff + ruff-format + mypy(strict) + sqlfluff + pytest(+coverage) + dbt build, plus a
  Java job that runs the Spark idempotency/DLQ proof.

## Next session (in priority order)
1. **Phase 3 — silver.** PySpark clean/conform; **SCD2** dimension for taxi zones; dedup carried
   from bronze; **Great Expectations** suite + checkpoint as a fail-closed gate bronze→silver.
   Point `dbt stg_trips` at the silver Delta table (replacing the parquet fixture read).
2. **Phase 5 — Dagster.** Model every layer as a software-defined asset (backfill, stream-once,
   silver, dbt marts) with upstream/downstream lineage, a schedule, a freshness SLA + sensor.
   Un-stub the `dagster` compose service.
3. **Phase 6 — query.** Add a Hive metastore + Trino `delta` catalog so gold is queryable over the
   real lake; one analytical notebook answering a concrete question (e.g. peak-hour revenue by zone).
4. **Phase 7 — performance.** `OPTIMIZE` + Z-ORDER on bronze/silver; incremental dbt models; a
   measured before/after on real NYC TLC data via `scripts/download_tlc.py`, written into the README.

## Known limitations (tracked, not hidden)
- `make repro` requires the Docker stack up (Spark/Redpanda/MinIO) — by design; the no-Docker
  proofs live in the unit + Spark test layers and in CI.
- Gold currently builds from the committed parquet fixture, not the silver Delta table (Phase 3/4
  seam). The dbt model carries a comment marking the swap.
- Dagster and the Trino Delta catalog are present but not yet wired (Phases 5/6).
