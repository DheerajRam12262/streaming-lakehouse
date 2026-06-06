"""The headline property, proven on Spark + Delta: replaying the same events does NOT duplicate.

Marked ``spark`` (needs a JVM + the [spark] extra) so it runs in the CI integration job and is
skipped on the pure-Python layer. Writes to a local-filesystem Delta table — no MinIO needed.
"""

from __future__ import annotations

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from streaming_lakehouse.bronze import bronze_count, ingest_value_df
from streaming_lakehouse.generator import GeneratorConfig, generate_wire_batch
from streaming_lakehouse.spark_testing import wire_events_df

pytestmark = pytest.mark.spark


def test_replay_produces_no_duplicate_rows(spark, tmp_path) -> None:  # type: ignore[no-untyped-def]
    cfg = GeneratorConfig(count=1500, seed=42)
    expected = generate_wire_batch(cfg).stats.n_distinct  # ground-truth distinct trips
    bronze = str(tmp_path / "bronze")
    dlq = str(tmp_path / "bronze_dlq")
    values = wire_events_df(spark, cfg)

    # First ingest: bronze should hold exactly the distinct trips (duplicates collapsed).
    ingest_value_df(spark, values, bronze_path=bronze, dlq_path=dlq, source="stream")
    first = bronze_count(spark, bronze)
    assert first == expected

    # Replay the identical batch: MERGE-on-event_id makes it a no-op.
    ingest_value_df(spark, values, bronze_path=bronze, dlq_path=dlq, source="stream")
    second = bronze_count(spark, bronze)
    assert second == expected, f"replay duplicated rows: {first} -> {second}"


def test_invalid_records_go_to_dlq_not_bronze(spark, tmp_path) -> None:  # type: ignore[no-untyped-def]
    cfg = GeneratorConfig(count=1500, seed=7, invalid_rate=0.05)
    batch = generate_wire_batch(cfg)
    assert batch.stats.n_invalid > 0
    bronze = str(tmp_path / "bronze")
    dlq = str(tmp_path / "bronze_dlq")

    ingest_value_df(
        spark, wire_events_df(spark, cfg), bronze_path=bronze, dlq_path=dlq, source="stream"
    )

    assert bronze_count(spark, bronze) == batch.stats.n_distinct  # only valid rows
    dlq_rows = spark.read.format("delta").load(dlq).count()
    assert dlq_rows == batch.stats.n_invalid  # every bad record captured, none dropped
