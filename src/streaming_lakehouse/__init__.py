"""streaming-lakehouse: an idempotent, contract-enforced streaming medallion lakehouse.

The package is intentionally split so the *logic* (contracts, event generation, data-quality
expectations, gold transforms) is importable and unit-testable on pure Python, while the
*distributed runtime* (Spark Structured Streaming, Delta, Redpanda) lives behind optional
extras that require a JVM. See docs/DECISIONS.md for the rationale.
"""

__version__ = "0.1.0"
