# quality/ — data-quality gates (Phase 3)

> **Status: labelled stub.** The gold layer already has fail-closed dbt tests; the
> Great Expectations gate between **bronze → silver** lands in Phase 3.

This directory will hold:
- `expectations/` — GE expectation suites (e.g. `silver_trips.json`): non-null keys, ranges on
  fares/distance, accepted enums for `vendor_id` / `payment_type`, referential checks on zones.
- `checkpoints/` — GE checkpoints run by the silver Dagster asset. A failed expectation **raises
  and stops the pipeline** (fail-closed), surfacing in Dagster — it does not warn-and-continue.

Until then, the contract gate at ingestion (`src/streaming_lakehouse/spark_schemas.py`, with bad
records routed to the DLQ) and the dbt tests on gold are the active quality gates.
