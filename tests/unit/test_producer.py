"""Producer message-building is pure and broker-free, so it is fully unit-testable."""

from __future__ import annotations

import json
from collections import Counter

from streaming_lakehouse.config import Settings
from streaming_lakehouse.generator import GeneratorConfig, generate_wire_batch
from streaming_lakehouse.producer import encode_event, iter_messages


def test_encode_event_keys_by_event_id_and_roundtrips() -> None:
    event = {"event_id": "trip-1", "vendor_id": 2, "total_amount": 9.5}
    key, value = encode_event(event)
    assert key == b"trip-1"
    assert json.loads(value) == event


def test_iter_messages_emits_one_per_wire_event() -> None:
    cfg = GeneratorConfig(count=1000, seed=11)
    batch = generate_wire_batch(cfg)
    messages = list(iter_messages(cfg))
    assert len(messages) == batch.stats.n_emitted


def test_duplicate_events_reuse_their_key() -> None:
    cfg = GeneratorConfig(count=1000, seed=2, duplicate_rate=0.1, invalid_rate=0.0)
    key_counts = Counter(key for key, _ in iter_messages(cfg))
    repeated = [k for k, c in key_counts.items() if c > 1]
    # Every repeated key is a real duplicate delivery of an existing trip.
    assert repeated
    assert all(k.startswith(b"trip-") for k in repeated)


def test_settings_reads_env_overrides(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    monkeypatch.setenv("PRODUCER_RATE_PER_SEC", "1234")
    s = Settings.from_env()
    assert s.kafka_bootstrap_servers == "redpanda:9092"
    assert s.producer_rate_per_sec == 1234.0
    # Untouched fields keep their defaults.
    assert s.trips_topic == "trips.raw.v1"
