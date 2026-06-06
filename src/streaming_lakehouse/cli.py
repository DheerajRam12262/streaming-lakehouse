"""`slh` — a small CLI over the broker-/JVM-free core (contracts + generator).

These commands are handy in CI and for poking at the contract without standing up the stack.
Streaming/Spark jobs are launched separately via the Makefile (they need the JVM image).
"""

from __future__ import annotations

import json
from pathlib import Path

import typer

from streaming_lakehouse.contracts import check_compatibility, load_schema, validate_record
from streaming_lakehouse.generator import GeneratorConfig, generate_wire_batch

app = typer.Typer(add_completion=False, help="streaming-lakehouse utilities")


@app.command()
def validate(path: Path) -> None:
    """Validate a JSON event file against the trip contract."""
    record = json.loads(path.read_text())
    result = validate_record(record)
    if result.ok:
        typer.echo("✅ valid")
        raise typer.Exit(0)
    typer.echo(f"❌ invalid: {result.reason}")
    raise typer.Exit(1)


@app.command("check-compat")
def check_compat(new_schema: Path, base_version: int = 1) -> None:
    """Check a proposed schema for backward-compatibility against a committed version."""
    report = check_compatibility(load_schema(base_version), json.loads(new_schema.read_text()))
    if report.compatible:
        typer.echo("✅ backward-compatible")
        raise typer.Exit(0)
    typer.echo("❌ breaking changes:")
    for change in report.breaking_changes:
        typer.echo(f"  - {change}")
    raise typer.Exit(1)


@app.command()
def gen(count: int = 1000, seed: int = 42) -> None:
    """Summarise a deterministic batch (distinct / duplicates / late / invalid)."""
    stats = generate_wire_batch(GeneratorConfig(count=count, seed=seed)).stats
    typer.echo(
        f"distinct={stats.n_distinct} duplicates={stats.n_duplicates} "
        f"late={stats.n_late} invalid={stats.n_invalid} emitted={stats.n_emitted}"
    )


if __name__ == "__main__":
    app()
