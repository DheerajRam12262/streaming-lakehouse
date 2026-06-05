"""Backward-compatibility checker for contract evolution.

Definition used here: schema ``new`` is **backward-compatible** with ``old`` iff every record
that validates under ``old`` also validates under ``new``. That is the property that lets a
producer roll forward without breaking existing consumers/bronze.

This is intentionally a *focused* checker over the constraint dimensions this contract uses
(required set, types, enums, numeric/length bounds, additionalProperties) rather than a general
JSON-Schema subsumption engine — it is small enough to read and audit, and it is wired into CI
so a breaking change is caught at PR time. See contracts/CONTRACT.md.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class CompatibilityReport:
    compatible: bool
    breaking_changes: list[str] = field(default_factory=list)

    def raise_for_status(self) -> None:
        if not self.compatible:
            joined = "\n  - ".join(self.breaking_changes)
            raise ValueError(f"schema change is NOT backward-compatible:\n  - {joined}")


def _required(schema: dict[str, Any]) -> set[str]:
    return set(schema.get("required", []))


def _props(schema: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return schema.get("properties", {}) or {}


def check_compatibility(old: dict[str, Any], new: dict[str, Any]) -> CompatibilityReport:
    """Return a report of every way ``new`` would reject a record ``old`` accepted."""
    breaks: list[str] = []

    # 1. New required fields reject old records that omit them.
    for added in sorted(_required(new) - _required(old)):
        breaks.append(f"'{added}' was added to 'required' (rejects records that omit it)")

    old_props, new_props = _props(old), _props(new)

    for name in sorted(old_props.keys() & new_props.keys()):
        o, n = old_props[name], new_props[name]

        # 2. Type changes.
        if "type" in o and "type" in n and o["type"] != n["type"]:
            breaks.append(f"'{name}.type' changed {o['type']!r} -> {n['type']!r}")

        # 3. Enum narrowing (removing an allowed value, or adding an enum where none existed).
        if "enum" in o and "enum" in n:
            removed = set(_as_hashable(o["enum"])) - set(_as_hashable(n["enum"]))
            if removed:
                breaks.append(f"'{name}.enum' dropped value(s) {sorted(map(str, removed))}")
        elif "enum" in n and "enum" not in o:
            breaks.append(f"'{name}.enum' newly restricts a previously-unconstrained field")

        # 4. Numeric bound tightening.
        breaks += _check_bound(name, o, n, "minimum", tighten="raise")
        breaks += _check_bound(name, o, n, "maximum", tighten="lower")
        # 5. String length tightening.
        breaks += _check_bound(name, o, n, "minLength", tighten="raise")
        breaks += _check_bound(name, o, n, "maxLength", tighten="lower")

    # 6. additionalProperties narrowed from allowed -> disallowed rejects records with extras.
    if old.get("additionalProperties", True) and new.get("additionalProperties", True) is False:
        breaks.append("'additionalProperties' narrowed true -> false (rejects extra fields)")

    return CompatibilityReport(compatible=not breaks, breaking_changes=breaks)


def _check_bound(
    name: str, old: dict[str, Any], new: dict[str, Any], key: str, *, tighten: str
) -> list[str]:
    """A bound is breaking if it newly appears, or moves in the tightening direction.

    ``tighten='raise'`` (minimum/minLength): higher is stricter.
    ``tighten='lower'`` (maximum/maxLength): lower is stricter.
    """
    o, n = old.get(key), new.get(key)
    if n is None:
        return []  # constraint relaxed or unchanged
    if o is None:
        return [f"'{name}.{key}' newly constrains a previously-unbounded field"]
    stricter = n > o if tighten == "raise" else n < o
    return [f"'{name}.{key}' tightened {o} -> {n}"] if stricter else []


def _as_hashable(values: list[Any]) -> list[Any]:
    return [tuple(v) if isinstance(v, list) else v for v in values]
