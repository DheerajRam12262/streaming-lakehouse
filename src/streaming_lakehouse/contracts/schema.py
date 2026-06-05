"""Load and validate records against the canonical JSON-Schema contract.

The consumer calls :func:`validate_record` on every decoded Kafka message. A failing record
carries its errors to the DLQ; a passing record proceeds to bronze.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

from streaming_lakehouse.paths import schema_path


@dataclass(frozen=True)
class ValidationResult:
    """Outcome of validating one record against the contract."""

    ok: bool
    errors: list[str] = field(default_factory=list)

    @property
    def reason(self) -> str:
        """Single-line summary for DLQ metadata."""
        return "; ".join(self.errors) if self.errors else "ok"


@lru_cache(maxsize=4)
def load_schema(version: int = 1) -> dict[str, Any]:
    """Load and cache the JSON-Schema document for a contract version."""
    with schema_path(version).open(encoding="utf-8") as fh:
        schema: dict[str, Any] = json.load(fh)
    return schema


@lru_cache(maxsize=4)
def _validator(version: int = 1) -> Draft202012Validator:
    # format_checker makes `format: date-time` actually enforced (off by default in jsonschema).
    return Draft202012Validator(load_schema(version), format_checker=FormatChecker())


def validate_record(record: dict[str, Any], version: int = 1) -> ValidationResult:
    """Validate a decoded event against the contract.

    Returns *all* violations (not just the first) so the DLQ entry is actionable.
    """
    errors = sorted(_validator(version).iter_errors(record), key=lambda e: list(e.path))
    if not errors:
        return ValidationResult(ok=True)
    messages = [
        f"{'/'.join(str(p) for p in err.path) or '<root>'}: {err.message}" for err in errors
    ]
    return ValidationResult(ok=False, errors=messages)
