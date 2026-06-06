"""Typed runtime settings, sourced from environment variables (see .env.example).

Kept dependency-light (no pydantic-settings) so the core stays importable everywhere. Every
field has a default that matches the bundled docker-compose, so `Settings.from_env()` works with
an empty environment for local runs.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _f(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _i(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    # --- Kafka / Redpanda ---
    kafka_bootstrap_servers: str = "localhost:19092"
    trips_topic: str = "trips.raw.v1"
    dlq_topic: str = "trips.dlq.v1"

    # --- Object store / lake ---
    s3_endpoint: str = "http://localhost:9000"
    aws_access_key_id: str = "minioadmin"
    aws_secret_access_key: str = "minioadmin"
    aws_region: str = "us-east-1"
    lake_bucket: str = "lakehouse"
    bronze_path: str = "s3a://lakehouse/bronze"
    silver_path: str = "s3a://lakehouse/silver"
    checkpoint_path: str = "s3a://lakehouse/_checkpoints"

    # --- Producer replay controls ---
    producer_rate_per_sec: float = 500.0
    producer_duplicate_rate: float = 0.02
    producer_late_rate: float = 0.05
    producer_invalid_rate: float = 0.01
    producer_seed: int = 42

    # --- Spark ---
    spark_master: str = "local[*]"

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            kafka_bootstrap_servers=os.environ.get(
                "KAFKA_BOOTSTRAP_SERVERS", cls.kafka_bootstrap_servers
            ),
            trips_topic=os.environ.get("TRIPS_TOPIC", cls.trips_topic),
            dlq_topic=os.environ.get("TRIPS_DLQ_TOPIC", cls.dlq_topic),
            s3_endpoint=os.environ.get("S3_ENDPOINT", cls.s3_endpoint),
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", cls.aws_access_key_id),
            aws_secret_access_key=os.environ.get(
                "AWS_SECRET_ACCESS_KEY", cls.aws_secret_access_key
            ),
            aws_region=os.environ.get("AWS_REGION", cls.aws_region),
            lake_bucket=os.environ.get("LAKE_BUCKET", cls.lake_bucket),
            bronze_path=os.environ.get("BRONZE_PATH", cls.bronze_path),
            silver_path=os.environ.get("SILVER_PATH", cls.silver_path),
            checkpoint_path=os.environ.get("CHECKPOINT_PATH", cls.checkpoint_path),
            producer_rate_per_sec=_f("PRODUCER_RATE_PER_SEC", cls.producer_rate_per_sec),
            producer_duplicate_rate=_f("PRODUCER_DUPLICATE_RATE", cls.producer_duplicate_rate),
            producer_late_rate=_f("PRODUCER_LATE_RATE", cls.producer_late_rate),
            producer_invalid_rate=_f("PRODUCER_INVALID_RATE", cls.producer_invalid_rate),
            producer_seed=_i("PRODUCER_SEED", cls.producer_seed),
            spark_master=os.environ.get("SPARK_MASTER", cls.spark_master),
        )
