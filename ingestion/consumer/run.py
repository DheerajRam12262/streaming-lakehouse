"""Streaming consumer: Kafka topic -> BRONZE (Delta), idempotent and checkpointed.

    spark-submit ingestion/consumer/run.py            # run continuously
    spark-submit ingestion/consumer/run.py --once     # drain all available data, then exit

Delivery guarantee: Structured Streaming **checkpoints** Kafka offsets, and each micro-batch runs
an idempotent Delta ``MERGE`` keyed on ``event_id`` (see streaming_lakehouse.bronze). Together
that is **effectively-once** — a re-delivered or replayed event never produces a second bronze row.

Late / out-of-order events need no special handling here: the keyed merge accepts a row whenever
it arrives. Event-time **watermarking + windowing** live downstream, in the silver/gold feature
mart where they actually constrain aggregation state.
"""

from __future__ import annotations

import argparse
from typing import Any

from streaming_lakehouse.bronze import ingest_value_df
from streaming_lakehouse.config import Settings
from streaming_lakehouse.spark import KAFKA_PKG, build_spark


def _make_processor(bronze_path: str, dlq_path: str) -> Any:
    def process_batch(batch_df: Any, batch_id: int) -> None:
        values = batch_df.selectExpr("CAST(value AS STRING) AS value")
        ingest_value_df(
            batch_df.sparkSession,
            values,
            bronze_path=bronze_path,
            dlq_path=dlq_path,
            source="stream",
        )

    return process_batch


def main() -> None:
    settings = Settings.from_env()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--topic", default=settings.trips_topic)
    ap.add_argument("--bootstrap-servers", default=settings.kafka_bootstrap_servers)
    ap.add_argument("--bronze-path", default=settings.bronze_path)
    ap.add_argument("--dlq-path", default=f"{settings.bronze_path}_dlq")
    ap.add_argument("--checkpoint", default=f"{settings.checkpoint_path}/bronze")
    ap.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    ap.add_argument("--max-offsets-per-trigger", type=int, default=None, help="backpressure cap")
    ap.add_argument("--once", action="store_true", help="availableNow trigger: drain then stop")
    args = ap.parse_args()

    spark = build_spark("bronze-consumer", settings, extra_packages=[KAFKA_PKG])

    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
    )
    if args.max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))

    writer = (
        reader.load()
        .writeStream.foreachBatch(_make_processor(args.bronze_path, args.dlq_path))
        .option("checkpointLocation", args.checkpoint)
        .queryName("bronze-ingest")
    )
    query = (
        writer.trigger(availableNow=True)
        if args.once
        else writer.trigger(processingTime="10 seconds")
    )
    query.start().awaitTermination()


if __name__ == "__main__":
    main()
