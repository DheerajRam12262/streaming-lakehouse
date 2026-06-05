"""Download real NYC TLC yellow-taxi data for the volume / performance story.

The synthetic fixture proves correctness deterministically; this pulls the *real* dataset
(millions of rows/month) so the perf before/after in docs/DECISIONS.md is measured on real data.
Downloaded files land in data/raw/ which is gitignored — raw data is never committed.

    python scripts/download_tlc.py --month 2024-01 --month 2024-02
"""

from __future__ import annotations

import argparse
import urllib.request
from pathlib import Path

from streaming_lakehouse.paths import repo_root

# Official TLC distribution (parquet, one file per month).
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"


def download_month(month: str, dest_dir: Path) -> Path:
    dest_dir.mkdir(parents=True, exist_ok=True)
    url = BASE_URL.format(month=month)
    out = dest_dir / f"yellow_tripdata_{month}.parquet"
    if out.exists():
        print(f"skip (exists): {out.name}")
        return out
    print(f"downloading {url}")
    urllib.request.urlretrieve(url, out)  # fixed, trusted TLC host
    print(f"  -> {out} ({out.stat().st_size / 1e6:.1f} MB)")
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--month",
        action="append",
        required=True,
        metavar="YYYY-MM",
        help="month(s) to download, e.g. --month 2024-01 --month 2024-02",
    )
    ap.add_argument("--dest", default=None, help="destination dir (default data/raw/)")
    args = ap.parse_args()

    dest = Path(args.dest) if args.dest else repo_root() / "data" / "raw"
    for month in args.month:
        download_month(month, dest)


if __name__ == "__main__":
    main()
