"""Standalone idempotency proof, run inside the stack via `make verify-idempotency`.

Generates a deterministic batch, ingests it into a throwaway bronze path twice, and asserts the
row count equals the distinct-trip count both times. Exits non-zero on failure so it can gate a
pipeline / CI step.

    spark-submit tests/integration/verify_idempotency.py --count 5000 --seed 42
"""

from __future__ import annotations

import argparse
import sys

from streaming_lakehouse.bronze import bronze_count, ingest_value_df
from streaming_lakehouse.config import Settings
from streaming_lakehouse.generator import GeneratorConfig, generate_wire_batch
from streaming_lakehouse.spark import build_spark
from streaming_lakehouse.spark_testing import wire_events_df


def main() -> int:
    settings = Settings.from_env()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--count", type=int, default=5000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--bronze-path", default=f"{settings.bronze_path}_verify")
    args = ap.parse_args()

    spark = build_spark("verify-idempotency", settings)
    cfg = GeneratorConfig(count=args.count, seed=args.seed)
    expected = generate_wire_batch(cfg).stats.n_distinct
    values = wire_events_df(spark, cfg).cache()

    ingest_value_df(spark, values, bronze_path=args.bronze_path, dlq_path=None, source="verify")
    first = bronze_count(spark, args.bronze_path)
    ingest_value_df(spark, values, bronze_path=args.bronze_path, dlq_path=None, source="verify")
    second = bronze_count(spark, args.bronze_path)
    spark.stop()

    ok = first == expected == second
    print(f"distinct_expected={expected} after_first={first} after_replay={second} -> ", end="")
    print("PASS ✅" if ok else "FAIL ❌")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
