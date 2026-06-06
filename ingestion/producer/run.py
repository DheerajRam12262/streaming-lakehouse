"""CLI: replay deterministic trip events into the Kafka topic.

    python -m ingestion.producer.run --count 5000 --seed 42 --topic trips.raw.v1

`--dry-run` builds and counts the messages without a broker (handy as a smoke test / in CI).
"""

from __future__ import annotations

import argparse

from streaming_lakehouse.config import Settings
from streaming_lakehouse.generator import GeneratorConfig
from streaming_lakehouse.producer import iter_messages, produce


def build_config(args: argparse.Namespace, settings: Settings) -> GeneratorConfig:
    return GeneratorConfig(
        count=args.count,
        seed=args.seed,
        duplicate_rate=args.duplicate_rate,
        late_rate=args.late_rate,
        invalid_rate=args.invalid_rate,
    )


def main() -> None:
    settings = Settings.from_env()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--count", type=int, default=5000)
    ap.add_argument("--seed", type=int, default=settings.producer_seed)
    ap.add_argument("--topic", default=settings.trips_topic)
    ap.add_argument("--bootstrap-servers", default=settings.kafka_bootstrap_servers)
    ap.add_argument("--rate", type=float, default=settings.producer_rate_per_sec)
    ap.add_argument("--duplicate-rate", type=float, default=settings.producer_duplicate_rate)
    ap.add_argument("--late-rate", type=float, default=settings.producer_late_rate)
    ap.add_argument("--invalid-rate", type=float, default=settings.producer_invalid_rate)
    ap.add_argument("--dry-run", action="store_true", help="build + count messages, no broker")
    args = ap.parse_args()

    cfg = build_config(args, settings)

    if args.dry_run:
        n = sum(1 for _ in iter_messages(cfg))
        print(f"[dry-run] would produce {n} messages to topic '{args.topic}'")
        return

    produce(
        cfg,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        rate_per_sec=args.rate,
    )


if __name__ == "__main__":
    main()
