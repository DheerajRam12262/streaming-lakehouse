"""Deterministic trip-event generator.

One seeded generator drives both ingestion paths (batch backfill + live stream) so every run is
reproducible. Crucially it *injects the hard cases on purpose*:

* **duplicates** — an exact re-delivery (same ``event_id``) emitted a few slots later, so the
  consumer's idempotent ``MERGE`` is actually exercised (and provable).
* **late / out-of-order** — an event whose ``event_ts`` is older than its neighbours' because it
  arrives late, so watermarking has something to handle.
* **contract violations** — separate, clearly-bad records (out-of-range / missing fields) that
  must be routed to the DLQ and must never reach bronze.

The valid trips are the ground truth: ``stats.n_distinct`` is exactly how many rows bronze
should contain after consuming the stream, no matter how many duplicates were sent.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from streaming_lakehouse.contracts.models import SCHEMA_VERSION, TripEventV1

DEFAULT_START = datetime(2024, 3, 1, 8, 0, 0, tzinfo=UTC)
# Weighted domains for plausible-looking data.
_PASSENGERS = [1, 1, 1, 1, 2, 2, 3, 4, 5, 6]
_PAYMENTS = [1, 1, 1, 1, 2, 2, 3, 4]  # mostly card, some cash, rare other


@dataclass(frozen=True)
class GeneratorConfig:
    count: int = 5000
    seed: int = 42
    start: datetime = DEFAULT_START
    span_hours: float = 6.0
    duplicate_rate: float = 0.02
    late_rate: float = 0.05
    late_max_slots: int = 8
    invalid_rate: float = 0.01
    n_zones: int = 263  # TLC taxi zones are 1..265; keep a margin


@dataclass
class BatchStats:
    n_distinct: int = 0
    n_duplicates: int = 0
    n_late: int = 0
    n_invalid: int = 0

    @property
    def n_emitted(self) -> int:
        return self.n_distinct + self.n_duplicates + self.n_invalid


@dataclass
class WireBatch:
    """Emission-ordered events ready for the Kafka value, plus what was injected."""

    events: list[dict[str, Any]] = field(default_factory=list)
    stats: BatchStats = field(default_factory=BatchStats)


def generate_trips(cfg: GeneratorConfig) -> list[TripEventV1]:
    """The N canonical, valid trips in event-time order (used to build the backfill fixture)."""
    rng = random.Random(cfg.seed)
    interval = timedelta(seconds=(cfg.span_hours * 3600) / max(1, cfg.count))
    trips: list[TripEventV1] = []
    for i in range(cfg.count):
        pickup = cfg.start + interval * i
        distance = round(max(0.1, rng.gammavariate(2.0, 1.4)), 2)
        duration_min = max(1.0, distance * 3.0 + rng.uniform(-1.5, 4.0))
        dropoff = pickup + timedelta(minutes=duration_min)
        payment = rng.choice(_PAYMENTS)
        fare = round(3.0 + 2.5 * distance + rng.uniform(0.0, 2.0), 2)
        tip = round(0.18 * fare, 2) if payment == 1 else 0.0
        tolls = round(rng.choice([0.0, 0.0, 0.0, 0.0, 6.55]), 2)
        trips.append(
            TripEventV1(
                schema_version=SCHEMA_VERSION,
                event_id=f"trip-{cfg.seed}-{i:09d}",
                # Event is emitted when the trip completes; this is the watermark clock.
                event_ts=dropoff + timedelta(seconds=2),
                vendor_id=rng.choice([1, 2]),
                pickup_datetime=pickup,
                dropoff_datetime=dropoff,
                passenger_count=rng.choice(_PASSENGERS),
                trip_distance=distance,
                pu_location_id=rng.randint(1, cfg.n_zones),
                do_location_id=rng.randint(1, cfg.n_zones),
                payment_type=payment,
                fare_amount=fare,
                tip_amount=tip,
                tolls_amount=tolls,
                total_amount=round(fare + tip + tolls + 1.0, 2),
            )
        )
    return trips


def generate_wire_batch(cfg: GeneratorConfig) -> WireBatch:
    """Build the on-the-wire event sequence with duplicates / late / invalid records injected.

    Reproducible: with the same config the returned ``events`` list is byte-for-byte identical,
    which is what makes the idempotency check a true equality assertion across runs.
    """
    # A dedicated RNG for *injection* decisions keeps trip content stable even if rates change.
    rng = random.Random(cfg.seed * 1_000_003 + 7)
    trips = generate_trips(cfg)
    stats = BatchStats(n_distinct=len(trips))

    # Each item gets a float sort key = base slot (+ jitter for late/dupes); a stable sort then
    # produces the arrival order. Ties keep insertion order (the `seq` counter guarantees it).
    keyed: list[tuple[float, int, dict[str, Any]]] = []
    seq = 0
    for i, trip in enumerate(trips):
        ev = trip.to_event_dict()

        slot: float
        if rng.random() < cfg.late_rate:
            # Arrives late: pushed several slots forward, so its event_ts is older than neighbours.
            slot = i + rng.randint(2, cfg.late_max_slots)
            stats.n_late += 1
        else:
            slot = float(i)
        keyed.append((slot, seq, ev))
        seq += 1

        if rng.random() < cfg.duplicate_rate:
            # Exact re-delivery a couple slots later — same event_id, must dedup to one row.
            keyed.append((i + rng.randint(1, 3), seq, dict(ev)))
            stats.n_duplicates += 1
            seq += 1

        if rng.random() < cfg.invalid_rate:
            keyed.append((i + 0.5, seq, _corrupt(ev, rng)))
            stats.n_invalid += 1
            seq += 1

    keyed.sort(key=lambda t: (t[0], t[1]))
    return WireBatch(events=[ev for _, _, ev in keyed], stats=stats)


def _corrupt(ev: dict[str, Any], rng: random.Random) -> dict[str, Any]:
    """Return a contract-violating copy with a distinct id (so it can't shadow a valid trip)."""
    bad = dict(ev)
    bad["event_id"] = "bad-" + str(ev["event_id"])
    kind = rng.choice(["range", "enum", "missing", "type"])
    if kind == "range":
        bad["pu_location_id"] = 9999  # > max 265
    elif kind == "enum":
        bad["vendor_id"] = 7  # not in {1, 2}
    elif kind == "missing":
        bad.pop("dropoff_datetime", None)  # required
    else:
        bad["event_ts"] = "not-a-timestamp"  # required field, unparseable -> DLQ
    return bad
