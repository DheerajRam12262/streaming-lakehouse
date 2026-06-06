"""Batch backfill: read a typed parquet source and idempotently load it into bronze.

    spark-submit ingestion/backfill/run.py --source data/fixtures/trips_sample.parquet

Reprocessing the same source is safe: the Delta MERGE on event_id means re-running the backfill
never duplicates rows. The source is contract-gated too, so a malformed historical file routes
bad rows to the DLQ instead of poisoning bronze.
"""

from __future__ import annotations

import argparse

from streaming_lakehouse.bronze import (
    BRONZE_COLUMNS,
    bronze_count,
    conform_to_bronze,
    merge_into_bronze,
    split_on_contract,
    write_dlq,
)
from streaming_lakehouse.config import Settings
from streaming_lakehouse.spark import build_spark


def main() -> None:
    settings = Settings.from_env()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--source", required=True, help="parquet path (typed trip rows)")
    ap.add_argument("--bronze-path", default=settings.bronze_path)
    ap.add_argument("--dlq-path", default=f"{settings.bronze_path}_dlq")
    args = ap.parse_args()

    spark = build_spark("backfill", settings)
    src = spark.read.parquet(args.source)

    valid, invalid = split_on_contract(src)
    bronze = conform_to_bronze(valid, source="backfill")
    merge_into_bronze(spark, bronze, args.bronze_path)
    write_dlq(invalid, args.dlq_path, source="backfill")

    total = src.count()
    rejected = invalid.count()
    print(
        f"backfill complete: read={total} valid={total - rejected} rejected={rejected} "
        f"bronze_rows={bronze_count(spark, args.bronze_path)} "
        f"(columns: {', '.join(BRONZE_COLUMNS)})"
    )
    spark.stop()


if __name__ == "__main__":
    main()
