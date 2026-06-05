# Data contract — `trips.raw.v1`

The contract is the agreement between the **producer** (event source) and the **consumer**
(the lakehouse). It is enforced in code at the edge: a record that violates it is routed to a
**dead-letter queue (DLQ)**, never silently dropped or written to bronze.

## Identity
| | |
|---|---|
| **Topic** | `trips.raw.v1` |
| **Schema** | [`schemas/trip_event.v1.json`](schemas/trip_event.v1.json) (JSON Schema 2020-12) |
| **Owner** | data-platform |
| **Natural key** | `event_id` — stable per trip; basis for idempotent dedup |
| **Event-time field** | `event_ts` — drives watermarking and late-data handling |
| **Partition field** | `pickup_date` (derived from `pickup_datetime`) |

## Guarantees the producer makes
1. `event_id` is **stable**: a re-sent (duplicate) event carries the *same* `event_id`, so the
   consumer's `MERGE` collapses it to one row.
2. Every required field is present and within the stated type/range, or the record is not emitted
   (the deterministic generator can *intentionally* emit violations to exercise the DLQ path —
   those are the test cases, not the contract).
3. `event_ts` is RFC 3339 and monotonic-ish, but **late and out-of-order** events are expected and
   allowed (the generator injects them on purpose).

## Guarantees the consumer makes
1. Unknown/extra fields are **tolerated** (`additionalProperties: true`) — additive producer
   changes never break ingestion.
2. A contract violation **fails closed**: the record goes to the DLQ with the validation error
   attached; bronze stays clean.

## Evolution policy (backward-compatible, additive-only)
A new minor version of the schema MUST accept every record the previous version accepted.
The compatibility checker ([`src/streaming_lakehouse/contracts/evolution.py`](../src/streaming_lakehouse/contracts/evolution.py))
enforces, in CI, that a proposed schema does **not**:

- add a field to `required` (would reject old records),
- remove an existing enum value (would reject old values),
- narrow a numeric `minimum`/`maximum` (would reject previously-valid numbers),
- change the `type` of an existing property.

Allowed without a major bump: adding **optional** properties, widening enums/ranges, relaxing
constraints, adding documentation. A change that fails the checker requires a **new major
version** (`trip_event.v2.json`, topic `trips.raw.v2`) and a dual-write/upgrade plan.

> Why this matters in an interview: "schema evolution" is where naive pipelines break in
> production. Encoding the compatibility rules as a CI gate means a breaking change is caught at
> PR time, not at 3am when bronze starts rejecting traffic.
