"""Producer core: turn generated trip events into keyed Kafka messages and (optionally) send them.

Split deliberately:
* :func:`encode_event` / :func:`iter_messages` are pure and unit-tested with no broker.
* :func:`produce` lazily imports ``confluent_kafka`` so importing this module never requires the
  JVM/native client — tests and the core stay light.

Messages are **keyed by ``event_id``** so a re-delivered duplicate lands on the same partition as
its original (preserving per-key order) and so log compaction, if enabled, collapses them.
"""

from __future__ import annotations

import json
import time
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from streaming_lakehouse.generator import GeneratorConfig, generate_wire_batch


def encode_event(event: dict[str, Any]) -> tuple[bytes, bytes]:
    """Return ``(key, value)`` bytes for a Kafka record. Key = event_id; value = canonical JSON."""
    key = str(event["event_id"]).encode("utf-8")
    value = json.dumps(event, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return key, value


def iter_messages(cfg: GeneratorConfig) -> Iterator[tuple[bytes, bytes]]:
    """Yield keyed messages for the whole generated batch, in arrival order."""
    for event in generate_wire_batch(cfg).events:
        yield encode_event(event)


@dataclass
class ProduceStats:
    produced: int = 0
    delivered: int = 0
    failed: int = 0


def produce(
    cfg: GeneratorConfig,
    *,
    bootstrap_servers: str,
    topic: str,
    rate_per_sec: float = 500.0,
    report_every: int = 1000,
) -> ProduceStats:
    """Replay the generated batch into Kafka at an approximate fixed rate.

    Uses an idempotent producer (``enable.idempotence``) so a broker-side retry cannot itself
    create a duplicate — application-level duplicates are still injected by the generator on
    purpose, and are what the consumer's MERGE is there to absorb.
    """
    from confluent_kafka import Producer  # lazy: only needed when actually sending

    stats = ProduceStats()

    def _on_delivery(err: Any, _msg: Any) -> None:
        if err is None:
            stats.delivered += 1
        else:
            stats.failed += 1

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "linger.ms": 20,
            "compression.type": "zstd",
        }
    )
    interval = 1.0 / rate_per_sec if rate_per_sec > 0 else 0.0
    for key, value in iter_messages(cfg):
        producer.produce(topic, key=key, value=value, on_delivery=_on_delivery)
        producer.poll(0)
        stats.produced += 1
        if stats.produced % report_every == 0:
            print(f"produced {stats.produced} (delivered={stats.delivered} failed={stats.failed})")
        if interval:
            time.sleep(interval)

    producer.flush()
    print(f"done: produced={stats.produced} delivered={stats.delivered} failed={stats.failed}")
    return stats
