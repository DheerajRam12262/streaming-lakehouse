"""Shared fixtures. The Spark session is built once per session and skipped when there is no JVM
(so `make test` on the pure-Python layer runs everywhere; Spark tests run in the CI JVM job)."""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from typing import Any

import pytest


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    if shutil.which("java") is None:  # pragma: no cover - environment dependent
        pytest.skip("Java runtime not available")
    from streaming_lakehouse.spark import build_spark

    session = build_spark("pytest")
    yield session
    session.stop()
