# orchestration/ — Dagster (Phase 5)

> **Status: labelled stub.** The `dagster` service exists in `docker-compose.yml` behind the
> `orchestration` profile and is wired in Phase 5.

This will hold a `slh_orchestration` package exposing Dagster **software-defined assets**:
- `bronze_backfill`, `bronze_stream` (the ingestion jobs as assets),
- `silver_trips`, `zone_scd2` (Phase 3 transforms),
- the dbt marts as assets via `dagster-dbt`,

with **upstream/downstream lineage**, a schedule, and a **freshness SLA + sensor** that alerts when
bronze goes stale. Bring it up with:

```bash
docker compose --profile orchestration up dagster   # http://localhost:3000
```
