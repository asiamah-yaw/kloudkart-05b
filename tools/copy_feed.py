"""Copy one run's feed files into a new run's folder, keeping each file's time.

A file's modification time is its landing time, which decides lateness, so it
is kept (shutil.copy2). Used to run both engines on exactly the same feed:
    python tools/copy_feed.py --from-run drill --run plaindrill

It only reads the source folder and writes a new one; it refuses if the new
folder already exists. Standard library only.
"""
from __future__ import annotations

import argparse
import shutil
import sys

from stack import REPO

LANDING = REPO / "landing"


def main() -> int:
    ap = argparse.ArgumentParser(description="Copy a run's feed files, keeping their times.")
    ap.add_argument("--from-run", required=True, help="run whose landing folder is copied")
    ap.add_argument("--run", required=True, help="new run name")
    args = ap.parse_args()
    source, target = LANDING / args.from_run, LANDING / args.run
    if not source.is_dir():
        print(f"STOPPED: source folder not found: {source}")
        return 1
    if target.exists():
        print(f"STOPPED: {target} already exists; choose another run name")
        return 1
    files = sorted(source.glob("events_*.csv"))
    target.mkdir(parents=True)
    for f in files:
        shutil.copy2(f, target / f.name)
    print(f"copied: {len(files)} files from {source.name}/ to {target.name}/, file times kept")
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
