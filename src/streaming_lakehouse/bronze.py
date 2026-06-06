"""Bronze layer: decode -> gate on the contract -> idempotently MERGE into Delta.

The same functions back both ingestion paths (batch backfill and streaming consumer), so bronze
behaves identically however a row arrived. Idempotency is structural: a Delta ``MERGE`` keyed on
``event_id`` with only ``whenNotMatchedInsert`` means a re-delivered or replayed event is a no-op,
not a duplicate. (Source rows are deduped within the batch first, because Delta MERGE rejects a
source that matches one target row more than once.)
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming_lakehouse.spark_schemas import (
    TIMESTAMP_FIELDS,
    WIRE_SCHEMA,
    dlq_reason,
    is_valid,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

MERGE_KEY = "event_id"

# Final bronze column order (contract fields + ingestion metadata).
_CONTRACT_COLUMNS = [f.name for f in WIRE_SCHEMA.fields]
BRONZE_COLUMNS = [*_CONTRACT_COLUMNS, "pickup_date", "_source", "_ingested_at"]


def parse_wire(df: DataFrame, value_col: str = "value") -> DataFrame:
    """Decode the JSON ``value`` column into typed contract columns (+ keep raw value for DLQ)."""
    parsed = df.withColumn("_p", F.from_json(F.col(value_col), WIRE_SCHEMA)).select(
        F.col(value_col).alias("value"), "_p.*"
    )
    for ts in TIMESTAMP_FIELDS:
        parsed = parsed.withColumn(ts, F.col(ts).cast("timestamp"))
    return parsed


def split_on_contract(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Partition decoded rows into (valid, invalid-with-reason). Invalid rows -> DLQ."""
    flagged = df.withColumn("_valid", is_valid())
    valid = flagged.filter(F.col("_valid")).drop("_valid")
    invalid = (
        flagged.filter(~F.col("_valid")).drop("_valid").withColumn("_dlq_reason", dlq_reason())
    )
    return valid, invalid


def conform_to_bronze(df: DataFrame, *, source: str) -> DataFrame:
    """Project to the bronze schema: contract columns + partition + ingestion metadata."""
    return (
        df.withColumn("pickup_date", F.to_date("pickup_datetime"))
        .withColumn("_source", F.lit(source))
        .withColumn("_ingested_at", F.current_timestamp())
        .select(*BRONZE_COLUMNS)
    )


def merge_into_bronze(spark: SparkSession, bronze_df: DataFrame, path: str) -> None:
    """Idempotent upsert by ``event_id``. First write creates the partitioned Delta table."""
    # Collapse intra-batch duplicates so MERGE sees at most one source row per key.
    deduped = bronze_df.dropDuplicates([MERGE_KEY])
    if DeltaTable.isDeltaTable(spark, path):
        (
            DeltaTable.forPath(spark, path)
            .alias("t")
            .merge(deduped.alias("s"), f"t.{MERGE_KEY} = s.{MERGE_KEY}")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        deduped.write.format("delta").partitionBy("pickup_date").mode("append").save(path)


def write_dlq(invalid_df: DataFrame, path: str, *, source: str) -> None:
    """Append rejected records (+ reason) to the DLQ Delta table. Never silently dropped."""
    if path is None:
        return
    (
        invalid_df.select(
            "value",
            "event_id",
            "_dlq_reason",
            F.lit(source).alias("_source"),
            F.current_timestamp().alias("_rejected_at"),
        )
        .write.format("delta")
        .mode("append")
        .save(path)
    )


def ingest_value_df(
    spark: SparkSession,
    value_df: DataFrame,
    *,
    bronze_path: str,
    dlq_path: str | None,
    source: str,
) -> None:
    """Full bronze step for one batch of raw JSON ``value`` rows.

    Shared by the streaming consumer's ``foreachBatch`` and the idempotency proof so both exercise
    the exact same decode -> gate -> merge path.
    """
    decoded = parse_wire(value_df)
    valid, invalid = split_on_contract(decoded)
    merge_into_bronze(spark, conform_to_bronze(valid, source=source), bronze_path)
    if dlq_path is not None:
        write_dlq(invalid, dlq_path, source=source)


def bronze_count(spark: SparkSession, path: str) -> int:
    """Row count of the bronze table (0 if it does not exist yet)."""
    if not DeltaTable.isDeltaTable(spark, path):
        return 0
    return int(spark.read.format("delta").load(path).count())


def read_parquet_as_wire(
    spark: SparkSession, source_path: str, columns: Sequence[str]
) -> DataFrame:
    """Read a typed parquet source and align it to the contract columns for the bronze path."""
    df = spark.read.parquet(source_path)
    return df.select(*[c for c in columns if c in df.columns])
