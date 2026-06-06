"""SparkSession factory wired for Delta Lake + S3A (MinIO).

All Maven coordinates live here so the version contract is in one place; jobs run via plain
``spark-submit`` and the session pulls these packages, rather than threading ``--packages`` through
the Makefile. ``configure_spark_with_delta_pip`` also registers the Delta SQL extension.

This module imports pyspark/delta and is therefore only importable where the ``[spark]`` extra
(and a JVM) is installed — i.e. inside the jobs/Spark container or the CI integration job. The
pure-Python core never imports it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from streaming_lakehouse.config import Settings

if TYPE_CHECKING:
    from collections.abc import Sequence

# Pinned to match the [spark]/[stream] extras in pyproject. Spark 3.5.1 -> Hadoop 3.3.4.
DELTA_PKG = "io.delta:delta-spark_2.12:3.2.0"
HADOOP_AWS_PKG = "org.apache.hadoop:hadoop-aws:3.3.4"
KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"


def build_spark(
    app_name: str,
    settings: Settings | None = None,
    *,
    extra_packages: Sequence[str] = (),
) -> SparkSession:
    """Create a Delta-enabled SparkSession configured to read/write the MinIO-backed lake.

    Pass ``extra_packages=[KAFKA_PKG]`` for streaming jobs. S3A config is inert for local-filesystem
    paths, so the same builder serves both the containerised stack and local-FS unit tests.
    """
    settings = settings or Settings.from_env()

    builder = (
        SparkSession.builder.appName(app_name)
        .master(settings.spark_master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        # --- S3A / MinIO ---
        .config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", settings.aws_access_key_id)
        .config("spark.hadoop.fs.s3a.secret.key", settings.aws_secret_access_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )

    spark = configure_spark_with_delta_pip(
        builder, extra_packages=[HADOOP_AWS_PKG, *extra_packages]
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
