"""Contract layer: typed model, JSON-Schema validation, and evolution compatibility."""

from __future__ import annotations

import copy

import pytest

from streaming_lakehouse.contracts import (
    TripEventV1,
    check_compatibility,
    load_schema,
    validate_record,
)


def _valid_record() -> dict[str, object]:
    return {
        "schema_version": 1,
        "event_id": "trip-000123",
        "event_ts": "2024-03-01T12:00:05Z",
        "vendor_id": 2,
        "pickup_datetime": "2024-03-01T11:58:00Z",
        "dropoff_datetime": "2024-03-01T12:10:00Z",
        "passenger_count": 1,
        "trip_distance": 2.4,
        "pu_location_id": 142,
        "do_location_id": 236,
        "payment_type": 1,
        "fare_amount": 11.5,
        "tip_amount": 2.0,
        "tolls_amount": 0.0,
        "total_amount": 16.0,
    }


# ---- JSON-Schema validation ----------------------------------------------------------------


def test_valid_record_passes_schema_and_model() -> None:
    rec = _valid_record()
    assert validate_record(rec).ok
    model = TripEventV1.model_validate(rec)
    assert model.natural_key == ("trip-000123",)
    assert model.pickup_date == "2024-03-01"


def test_missing_required_field_is_rejected_with_reason() -> None:
    rec = _valid_record()
    del rec["pu_location_id"]
    result = validate_record(rec)
    assert not result.ok
    assert any("pu_location_id" in e for e in result.errors)


def test_out_of_range_value_is_rejected() -> None:
    rec = _valid_record()
    rec["pu_location_id"] = 999  # max is 265
    assert not validate_record(rec).ok


def test_bad_enum_is_rejected() -> None:
    rec = _valid_record()
    rec["vendor_id"] = 7  # only 1, 2 allowed
    assert not validate_record(rec).ok


def test_additive_extra_field_is_tolerated() -> None:
    rec = _valid_record()
    rec["surcharge_v2"] = 1.25  # additionalProperties: true
    assert validate_record(rec).ok
    assert TripEventV1.model_validate(rec).surcharge_v2 == 1.25  # type: ignore[attr-defined]


# ---- Evolution / backward-compatibility ----------------------------------------------------


def test_adding_optional_property_is_compatible() -> None:
    old = load_schema(1)
    new = copy.deepcopy(old)
    new["properties"]["congestion_surcharge"] = {"type": "number", "minimum": 0}
    assert check_compatibility(old, new).compatible


def test_adding_required_field_is_breaking() -> None:
    old = load_schema(1)
    new = copy.deepcopy(old)
    new["required"].append("congestion_surcharge")
    report = check_compatibility(old, new)
    assert not report.compatible
    assert any("required" in c for c in report.breaking_changes)


def test_removing_enum_value_is_breaking() -> None:
    old = load_schema(1)
    new = copy.deepcopy(old)
    new["properties"]["vendor_id"]["enum"] = [1]  # dropped 2
    report = check_compatibility(old, new)
    assert not report.compatible
    with pytest.raises(ValueError, match=r"(?i)not backward-compatible"):
        report.raise_for_status()


def test_narrowing_numeric_bound_is_breaking() -> None:
    old = load_schema(1)
    new = copy.deepcopy(old)
    new["properties"]["pu_location_id"]["maximum"] = 200  # was 265
    assert not check_compatibility(old, new).compatible


def test_type_change_is_breaking() -> None:
    old = load_schema(1)
    new = copy.deepcopy(old)
    new["properties"]["trip_distance"]["type"] = "string"
    assert not check_compatibility(old, new).compatible


def test_schema_is_self_compatible() -> None:
    old = load_schema(1)
    assert check_compatibility(old, copy.deepcopy(old)).compatible
