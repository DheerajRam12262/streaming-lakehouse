# Design decisions

Why the platform is built the way it is — the answers I want to be able to give in an interview.
Each record states the decision, the alternatives, and what changes at scale.

---

## Medallion (bronze → silver → gold)
**Decision.** Three layers with explicit ownership and a contract between each. Bronze is raw +
idempotently merged; silver is typed/conformed/deduped; gold is analytics marts + a feature mart.

**Why.** It separates concerns that fail for different reasons: ingestion correctness (bronze),
modelling correctness (silver), and business semantics (gold). A bad transform in gold can be
rebuilt from silver without re-ingesting; a schema change in the source only touches bronze's
decode step. The boundaries are where the data-quality gates live.

---

## Delivery guarantee: effectively-once, stated honestly
**Decision.** Don't claim exactly-once. Claim **effectively-once** and prove it.

**How it's achieved.**
1. Structured Streaming **checkpoints** Kafka offsets, so a restart resumes without reprocessing
   committed offsets (at-least-once from the source).
2. Each micro-batch performs a Delta **`MERGE` keyed on `event_id`** with only
   `whenNotMatchedInsert`. A re-delivered/replayed event matches an existing row and is a no-op.
3. Within a batch, the source is deduped first (`dropDuplicates(["event_id"])`) because Delta
   MERGE forbids a source row matching one target row more than once.

The net effect downstream is *as if* each event were processed once. The proof is a test
([tests/integration/test_bronze_idempotency.py](../tests/integration/test_bronze_idempotency.py)):
ingest a batch with injected duplicates, then replay the identical batch — bronze row count equals
the distinct-trip count both times.

**Why not exactly-once.** True end-to-end exactly-once needs a transactional sink coordinated with
source-offset commits. Delta gives atomic commits per micro-batch but offset-commit and
table-commit are not one distributed transaction, so a failure between them can reprocess a batch —
which is exactly why the idempotent key matters. Honest > impressive.

---

## Two places the contract is enforced (and why that's deliberate)
The JSON Schema in `contracts/` is the **canonical** spec. It is enforced in two runtimes:
- **Python** (`contracts/schema.py`, `jsonschema` + RFC-3339 format) — used in tests and tooling;
  exhaustive, returns every violation.
- **Spark** (`spark_schemas.py`, `is_valid()` as a column) — the streaming gate, vectorized so it
  runs at DataFrame speed instead of row-by-row Python.

The Spark gate enforces the *enforceable* subset (required-not-null, enums, ranges); a malformed
**optional** field is coerced to null and kept, while any required/domain violation is routed to the
**DLQ**. The duplication is a conscious trade of a little DRY for a lot of throughput; the canonical
schema is the single source of truth and the evolution checker gates changes to it.

---

## Schema evolution as a CI gate
**Decision.** Encode backward-compatibility rules as code (`contracts/evolution.py`) and run them in
CI, rather than relying on a registry's compatibility setting alone.

**Why.** "Schema evolution" is where naive pipelines break in production. `check_compatibility`
fails a PR that adds a required field, drops an enum value, narrows a bound, or changes a type —
the changes that would make bronze start rejecting previously-valid traffic. Additive changes
(new optional fields, widened ranges) pass. A breaking change forces a new major version + topic.

**At scale.** Pair this with the Redpanda **Schema Registry** (already exposed in compose) so
producers register schemas and the broker rejects incompatible writes at the edge too —
defence in depth.

---

## Data-quality gates that fail closed
**Decision.** DQ checks sit **between layers** and a failure **stops** the pipeline; it does not
warn-and-continue. Contract violations at ingest go to a DLQ; gold invariants (e.g. `tip_rate ∈
[0,1]`) are dbt tests that fail the build.

**Why.** A pipeline that silently passes bad data is worse than one that stops — the bad data is
expensive to find and unwind later. Great Expectations suites between bronze→silver are the next
gate (Phase 3); the dbt tests already gate gold today.

---

## Stack choices
| Choice | Picked | Over | Because |
|---|---|---|---|
| Broker | **Redpanda** | Kafka | Kafka API, no ZooKeeper, single binary — seconds to start, light for CI/laptop. |
| Stream engine | **Spark Structured Streaming** | Flink | The idempotency/checkpoint/Delta-MERGE story is first-class; one engine for batch + stream. |
| Table format | **Delta Lake** | Iceberg | ACID `MERGE`, schema enforcement, and time travel make idempotent upserts and contract breaks trivial; great PySpark local story. |
| Orchestrator | **Dagster** | Airflow | Software-defined **assets** give lineage + freshness SLAs natively (Phase 5). |
| Gold/query | **dbt-duckdb** + Trino | dbt-spark | DuckDB builds + tests gold in CI with no warehouse/JVM; Trino is the interactive query head. |

---

## Why Spark runs in `local[*]` here
At sample volume a Spark master+worker buys nothing but operational weight. `local[*]` exercises the
identical code path (the streaming/merge logic is mode-agnostic). Scaling out is a config change
(`SPARK_MASTER` + a cluster), not a rewrite — called out so a reviewer doesn't mistake it for a gap.

---

## Partitioning & performance (current + planned)
- **Bronze** is partitioned by `pickup_date` — the natural time-pruning key for backfills and most
  reads. `event_id` is the merge key.
- **Planned (Phase 7):** Delta `OPTIMIZE` compaction + Z-ORDER on `pu_location_id` for the
  zone-heavy gold queries, and incremental dbt models on the daily marts. The README will carry a
  measured before/after on the real TLC data pulled via `scripts/download_tlc.py`.

---

## What changes at 100× volume / PB scale
- **Ingestion:** more Kafka partitions + Spark executors; `maxOffsetsPerTrigger` for backpressure
  (already wired). Watch small-file growth → scheduled compaction becomes mandatory, not optional.
- **Storage/cost:** lifecycle bronze to cheaper tiers; partition pruning + Z-ORDER to bound scan
  cost; consider partition evolution (an Iceberg strength) if the time key proves wrong.
- **State:** windowed silver/gold features need explicit **watermarks** to bound state; late events
  beyond the watermark go to a side output rather than silently dropping.
- **Governance:** Schema Registry enforcement at the broker; data contracts versioned and owned;
  freshness SLAs with alerting (Dagster sensors).
