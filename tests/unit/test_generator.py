"""The generator must be deterministic and must actually inject the hard cases."""

from __future__ import annotations

from itertools import pairwise

from streaming_lakehouse.contracts import validate_record
from streaming_lakehouse.generator import GeneratorConfig, generate_trips, generate_wire_batch


def test_generation_is_deterministic() -> None:
    cfg = GeneratorConfig(count=500, seed=7)
    a = generate_wire_batch(cfg)
    b = generate_wire_batch(cfg)
    assert a.events == b.events
    assert a.stats == b.stats


def test_distinct_trip_count_matches_count() -> None:
    cfg = GeneratorConfig(count=1000, seed=1)
    trips = generate_trips(cfg)
    assert len(trips) == 1000
    assert len({t.event_id for t in trips}) == 1000  # ids are unique


def test_duplicates_share_event_id_and_inflate_the_stream() -> None:
    cfg = GeneratorConfig(count=2000, seed=3, duplicate_rate=0.1, invalid_rate=0.0, late_rate=0.0)
    batch = generate_wire_batch(cfg)
    valid_ids = [e["event_id"] for e in batch.events]
    # More emitted than distinct -> duplicates are real re-deliveries of existing ids.
    assert len(valid_ids) == cfg.count + batch.stats.n_duplicates
    assert len(set(valid_ids)) == cfg.count
    assert batch.stats.n_duplicates > 0


def test_valid_events_pass_and_injected_bad_events_fail_the_contract() -> None:
    cfg = GeneratorConfig(count=2000, seed=5, invalid_rate=0.05)
    batch = generate_wire_batch(cfg)
    assert batch.stats.n_invalid > 0

    good = [e for e in batch.events if not str(e["event_id"]).startswith("bad-")]
    bad = [e for e in batch.events if str(e["event_id"]).startswith("bad-")]
    assert all(validate_record(e).ok for e in good)
    assert all(not validate_record(e).ok for e in bad)
    assert len(bad) == batch.stats.n_invalid


def test_late_events_arrive_out_of_order() -> None:
    cfg = GeneratorConfig(count=2000, seed=9, late_rate=0.1, duplicate_rate=0.0, invalid_rate=0.0)
    batch = generate_wire_batch(cfg)
    timestamps = [e["event_ts"] for e in batch.events]
    # If nothing were late, event_ts would be non-decreasing in arrival order.
    out_of_order = sum(1 for a, b in pairwise(timestamps) if b < a)
    assert out_of_order > 0
    assert batch.stats.n_late > 0
