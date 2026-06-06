"""Spark-side schema + the contract gate.

The JSON Schema in ``contracts/`` is the canonical spec; here we express the *enforceable,
vectorized* subset as Spark columns so the streaming gate runs at DataFrame speed instead of
row-by-row Python. The two are kept in sync deliberately (see docs/DECISIONS.md "Two places the
contract is enforced").
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Timestamps arrive as RFC-3339 strings and are cast to TimestampType during conform; an
# unparseable value casts to NULL and is caught by the required-field check below.
WIRE_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType()),
        StructField("event_id", StringType()),
        StructField("event_ts", StringType()),
        StructField("vendor_id", IntegerType()),
        StructField("pickup_datetime", StringType()),
        StructField("dropoff_datetime", StringType()),
        StructField("passenger_count", IntegerType()),
        StructField("trip_distance", DoubleType()),
        StructField("pu_location_id", IntegerType()),
        StructField("do_location_id", IntegerType()),
        StructField("payment_type", IntegerType()),
        StructField("fare_amount", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("tolls_amount", DoubleType()),
        StructField("total_amount", DoubleType()),
    ]
)

#: Columns that must be present and parseable (mirrors `required` in trip_event.v1.json).
REQUIRED_FIELDS = (
    "schema_version",
    "event_id",
    "event_ts",
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "pu_location_id",
    "do_location_id",
)

# Timestamp columns parsed during conform (string -> TimestampType).
TIMESTAMP_FIELDS = ("event_ts", "pickup_datetime", "dropoff_datetime")


def is_valid() -> Column:
    """Boolean column: True when a (conformed) row satisfies the contract."""
    required_ok = F.lit(True)
    for field in REQUIRED_FIELDS:
        required_ok = required_ok & F.col(field).isNotNull()

    domain_ok = (
        (F.col("schema_version") == 1)
        & F.col("vendor_id").isin(1, 2)
        & F.col("pu_location_id").between(1, 265)
        & F.col("do_location_id").between(1, 265)
        # Optional fields: null is allowed, but if present must be in range.
        & (F.col("passenger_count").isNull() | F.col("passenger_count").between(0, 9))
        & (F.col("payment_type").isNull() | F.col("payment_type").between(1, 6))
        & (F.col("trip_distance").isNull() | (F.col("trip_distance") >= 0))
    )
    return required_ok & domain_ok


def dlq_reason() -> Column:
    """First failing check, as a human-readable string for the DLQ row."""
    checks = [
        (F.col("event_id").isNull(), "event_id missing"),
        (F.col("event_ts").isNull(), "event_ts missing/unparseable"),
        (F.col("pickup_datetime").isNull(), "pickup_datetime missing/unparseable"),
        (F.col("dropoff_datetime").isNull(), "dropoff_datetime missing/unparseable"),
        (~F.col("vendor_id").isin(1, 2), "vendor_id out of domain {1,2}"),
        (~F.col("pu_location_id").between(1, 265), "pu_location_id out of range [1,265]"),
        (~F.col("do_location_id").between(1, 265), "do_location_id out of range [1,265]"),
    ]
    reason = F.when(checks[0][0], F.lit(checks[0][1]))
    for cond, msg in checks[1:]:
        reason = reason.when(cond, F.lit(msg))
    return reason.otherwise(F.lit("contract violation"))
