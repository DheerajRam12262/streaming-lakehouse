"""Helpers for Spark-backed tests / proofs (kept in the package so scripts + tests share them)."""

from __future__ import annotations

import json

from pyspark.sql import DataFrame, SparkSession

from streaming_lakehouse.generator import GeneratorConfig, generate_wire_batch


def wire_events_df(spark: SparkSession, cfg: GeneratorConfig) -> DataFrame:
    """A single-column ``value`` DataFrame of JSON event strings — mimics the Kafka value column."""
    batch = generate_wire_batch(cfg)
    rows = [(json.dumps(event, separators=(",", ":")),) for event in batch.events]
    return spark.createDataFrame(rows, "value string")
