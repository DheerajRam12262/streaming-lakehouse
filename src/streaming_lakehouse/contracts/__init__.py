"""Data-contract enforcement: the typed event model, the JSON-Schema validator, and the
backward-compatibility checker used as a CI gate on schema changes."""

from streaming_lakehouse.contracts.evolution import (
    CompatibilityReport,
    check_compatibility,
)
from streaming_lakehouse.contracts.models import NATURAL_KEY, TripEventV1
from streaming_lakehouse.contracts.schema import (
    ValidationResult,
    load_schema,
    validate_record,
)

__all__ = [
    "NATURAL_KEY",
    "CompatibilityReport",
    "TripEventV1",
    "ValidationResult",
    "check_compatibility",
    "load_schema",
    "validate_record",
]
