"""Typed, in-code representation of the trip event.

This mirrors ``contracts/schemas/trip_event.v1.json`` (the JSON Schema is the canonical
contract; this model is the ergonomic Python view used by the generator and producer).
Pydantic enforces the same field-level rules at object-construction time, so producing an
invalid event fails fast in Python before it ever reaches Kafka.
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator

#: Natural key for the trip — the column set a downstream MERGE dedups on.
NATURAL_KEY: tuple[str, ...] = ("event_id",)

SCHEMA_VERSION = 1


class TripEventV1(BaseModel):
    """One completed taxi trip. Field constraints mirror trip_event.v1.json."""

    # extra="allow" matches the contract's additionalProperties: true — additive producer
    # fields are tolerated rather than rejected.
    model_config = ConfigDict(extra="allow")

    schema_version: int = Field(default=SCHEMA_VERSION)
    event_id: str = Field(min_length=1, max_length=64)
    event_ts: datetime
    vendor_id: int = Field(description="1 or 2")
    pickup_datetime: datetime
    dropoff_datetime: datetime
    passenger_count: int | None = Field(default=None, ge=0, le=9)
    trip_distance: float | None = Field(default=None, ge=0)
    pu_location_id: int = Field(ge=1, le=265)
    do_location_id: int = Field(ge=1, le=265)
    payment_type: int | None = Field(default=None, ge=1, le=6)
    fare_amount: float | None = None
    tip_amount: float | None = Field(default=None, ge=0)
    tolls_amount: float | None = Field(default=None, ge=0)
    total_amount: float | None = None

    @field_validator("schema_version")
    @classmethod
    def _pin_version(cls, v: int) -> int:
        if v != SCHEMA_VERSION:
            raise ValueError(f"schema_version must be {SCHEMA_VERSION}, got {v}")
        return v

    @field_validator("vendor_id")
    @classmethod
    def _vendor_domain(cls, v: int) -> int:
        if v not in (1, 2):
            raise ValueError(f"vendor_id must be 1 or 2, got {v}")
        return v

    @property
    def natural_key(self) -> tuple[str, ...]:
        return (self.event_id,)

    @property
    def pickup_date(self) -> str:
        """Partition value used by bronze (YYYY-MM-DD)."""
        return self.pickup_datetime.date().isoformat()

    def to_event_dict(self) -> dict[str, object]:
        """JSON-serialisable dict suitable for the Kafka value (datetimes -> RFC 3339)."""
        return self.model_dump(mode="json")
