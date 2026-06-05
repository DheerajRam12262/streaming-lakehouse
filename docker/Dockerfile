# Single image used to run every JVM/Spark job (backfill, streaming consumer, transforms)
# and, behind a compose profile, the Dagster code location. Keeping one image means the
# orchestrator runs the exact same code path as the CLI.
FROM python:3.11-slim-bookworm

# Java 17 is required by Spark 3.5 / Delta 3.2. procps gives `ps` (Spark expects it).
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jdk procps curl \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Install deps first (layer-cached) against just the metadata, then the source.
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir -e ".[spark,stream,quality,dbt]"

# Remaining project files (ingestion/, transforms/, dbt/, quality/, orchestration/, contracts/).
COPY . .

# Spark pulls the Kafka + Delta connector jars on first run via --packages; document the
# coordinates here so the version contract is explicit and greppable.
ENV SPARK_KAFKA_PACKAGE="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
ENV SPARK_DELTA_PACKAGE="io.delta:delta-spark_2.12:3.2.0"

CMD ["bash"]
