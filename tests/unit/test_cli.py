"""The `slh` CLI exercises the contract + generator core end-to-end."""

from __future__ import annotations

import json

from typer.testing import CliRunner

from streaming_lakehouse.cli import app

runner = CliRunner()


def test_validate_accepts_a_good_event(tmp_path) -> None:  # type: ignore[no-untyped-def]
    event = {
        "schema_version": 1,
        "event_id": "trip-1",
        "event_ts": "2024-03-01T12:00:00Z",
        "vendor_id": 1,
        "pickup_datetime": "2024-03-01T11:58:00Z",
        "dropoff_datetime": "2024-03-01T12:10:00Z",
        "pu_location_id": 100,
        "do_location_id": 200,
    }
    path = tmp_path / "ev.json"
    path.write_text(json.dumps(event))
    result = runner.invoke(app, ["validate", str(path)])
    assert result.exit_code == 0
    assert "valid" in result.stdout


def test_validate_rejects_and_exits_nonzero(tmp_path) -> None:  # type: ignore[no-untyped-def]
    path = tmp_path / "bad.json"
    path.write_text(json.dumps({"event_id": "x"}))  # missing required fields
    result = runner.invoke(app, ["validate", str(path)])
    assert result.exit_code == 1
    assert "invalid" in result.stdout


def test_gen_reports_injection_stats() -> None:
    result = runner.invoke(app, ["gen", "--count", "500", "--seed", "1"])
    assert result.exit_code == 0
    assert "distinct=500" in result.stdout
