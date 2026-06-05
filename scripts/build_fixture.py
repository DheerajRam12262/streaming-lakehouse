"""Regenerate the committed sample fixture (data/fixtures/trips_sample.parquet).

The fixture is small + deterministic so the batch backfill has something to read without
downloading the multi-hundred-MB real dataset. Regenerate with::

    python scripts/build_fixture.py --count 2000 --seed 42
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from streaming_lakehouse.generator import GeneratorConfig, generate_trips
from streaming_lakehouse.paths import repo_root


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--count", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default=None, help="output parquet path")
    args = ap.parse_args()

    out = Path(args.out) if args.out else repo_root() / "data" / "fixtures" / "trips_sample.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)

    trips = generate_trips(GeneratorConfig(count=args.count, seed=args.seed))
    frame = pd.DataFrame([t.model_dump(mode="python") for t in trips])
    frame.to_parquet(out, index=False)
    print(f"wrote {len(frame)} rows -> {out.relative_to(repo_root())}")


if __name__ == "__main__":
    main()
