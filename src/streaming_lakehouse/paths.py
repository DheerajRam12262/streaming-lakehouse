"""Filesystem anchors that work for editable installs (the deployment mode everywhere here).

The canonical contract artifacts live in ``contracts/`` at the repo root, not inside the
package, so we resolve the repo root by walking up to the directory that holds ``pyproject.toml``.
An explicit ``SLH_REPO_ROOT`` env var overrides the search (used in odd CI layouts).
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path


@lru_cache(maxsize=1)
def repo_root() -> Path:
    override = os.environ.get("SLH_REPO_ROOT")
    if override:
        return Path(override).resolve()
    here = Path(__file__).resolve()
    for parent in (here, *here.parents):
        if (parent / "pyproject.toml").is_file():
            return parent
    # Fall back to cwd so tests invoked from the repo still work.
    return Path.cwd()


def contracts_dir() -> Path:
    return repo_root() / "contracts"


def schema_path(version: int = 1) -> Path:
    return contracts_dir() / "schemas" / f"trip_event.v{version}.json"
