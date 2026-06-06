# CLAUDE.md — streaming-lakehouse

## Project
- **Name:** `streaming-lakehouse` (the GitHub repo MUST be named this exactly, everywhere)
- **Problem:** An original, high-volume data platform: ingest a real event stream, process it
  with **idempotent incremental pipelines** into a medallion lakehouse, model it with dbt,
  enforce **data contracts + quality gates**, and expose analytics + a feature mart — with full
  lineage and orchestration.
- **Why it matters:** Replaces tutorial forks with original data-engineering work and shows the
  *hard* parts: idempotency, effectively-once processing, schema evolution, data contracts, and
  performance at volume.
- **Stack (locked):** Python · **Redpanda** (Kafka API) · **Spark Structured Streaming** ·
  **Delta Lake** on MinIO/S3 · **dbt** (DuckDB target + Trino) · **Dagster** · **Great
  Expectations** · Docker Compose. Dataset: NYC TLC yellow-taxi trips (deterministic synthetic
  generator for repro; `scripts/download_tlc.py` for the real volume/perf story).
- **Status:** building — Phases 0–2 done & tested (scaffold, contracts, generator, producer,
  bronze ingestion + idempotency proof, gold marts/feature mart, CI). Phases 3–7 next. See
  [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md).
- **Role signal:** Data Engineer / ML Platform.

## How we work together (read first)
- Built to show senior-level engineering AND to defend every decision in an interview. Optimize
  for both — rationale lives in [docs/DECISIONS.md](docs/DECISIONS.md).
- **Explain before you build.** For non-trivial work, state the approach + 1–2 tradeoffs, then
  implement. Teach the *why*.
- **Commit incrementally** with Conventional Commits (`feat:`, `fix:`, `test:`, `docs:`,
  `refactor:`, `build:`, `ci:`, `chore:`). Never dump a layer — or the whole project — at once.
- **No fakery.** No placeholder text, no stubs presented as working, no tests that assert
  nothing. Intentional stubs are labelled (e.g. the Dagster compose service, Phase 5).
- **Clarity over cleverness.** If a reviewer would ask "why?", the answer is in the code, README,
  or `docs/DECISIONS.md`.

## Engineering bar (non-negotiable)
- **Reproducibility:** pinned deps; `docker compose up` brings the stack up; `make repro` runs
  backfill → stream → bronze and verifies idempotency deterministically on sample data.
- **Structure & typing:** clear module boundaries; the pure-Python core is `mypy --strict` clean;
  SQL is `sqlfluff`-linted; docstrings on public APIs. The JVM/streaming code is isolated behind
  the `[spark]` extra so the core stays importable everywhere.
- **Testing:** unit tests for contracts/generator/producer; a Spark test that *proves* idempotency
  + DLQ; dbt tests on gold; all in CI.
- **Data & secrets:** never commit raw data or secrets; only tiny deterministic fixtures under
  `data/fixtures/`; `.env.example` committed, real `.env` ignored.
- **CI/CD & quality:** GitHub Actions = `ruff` + `ruff format` + `mypy` + `sqlfluff` + `pytest` +
  `dbt build` (quality job) and the Spark idempotency proof (JVM job); `pre-commit` mirrors it.
- **Docs:** README skimmable in 60s; `docs/DECISIONS.md` for tradeoffs + "what changes at 100×/PB".

## Architecture, repo layout, build plan, and Definition of Done
See [README.md](README.md) (architecture + delivery guarantee), [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md)
(phase status + what's next), and [docs/DECISIONS.md](docs/DECISIONS.md) (the interview talking points:
why medallion; how idempotency/effectively-once is achieved; schema evolution + contract breaks;
where DQ gates live; partitioning/compaction; what changes at scale).

## Anti-patterns — do NOT
- Build a "pipeline" that breaks on re-run. Let bad data flow silently. Hardcode a single dataset path.
- Commit raw data or secrets. Leave `<FILL>` or a mismatched repo name.
- Re-pin or rename this to a fork — this must be original work.
