"""Build the header-contract test run: a copy of one run's feed plus planted files.

The planted files are copies of the source run's first file that has a header,
with columns 2 and 3 (event_time and session_id) swapped on every line, as if the
web team had reordered its columns:
- always, one that keeps its (swapped) header: the job must set aside every row
  as header_mismatch;
- with --headerless, also one without a header, which the header check cannot
  see: this measures what the job then does with the rows.
Every other file must be treated exactly as in the source run. Run on the host,
from the repository root:
    python tools/plant_header_test.py --from-run drill --run hdrtest
    python tools/plant_header_test.py --from-run drill --run hdrtest2 --headerless

It only reads the source run's folder and writes a new one; it refuses if the
new folder already exists. Standard library only.
"""
from __future__ import annotations

import argparse
import shutil
import sys

from stack import REPO  # also puts jobs/ on the path
from kloudkart.feed_contract import EXPECTED_COLUMNS, is_header_line  # noqa: E402

LANDING = REPO / "landing"
# Fixed names, on purpose: the same planted files in every test run, so the reports of
# different runs name the same files. Sequence numbers 900 and 901 are past any number a
# generator run reached. The time in the name is never read as a time: the job takes a
# file's landing time from the file itself, so the test does not depend on today's date.
PLANTED_NAME = "events_000900_20261219T235959.csv"
PLANTED_HEADERLESS_NAME = "events_000901_20261219T235959.csv"
SWAPPED = (EXPECTED_COLUMNS.index("event_time"), EXPECTED_COLUMNS.index("session_id"))


def swap_columns(line: str) -> str:
    """The line with the two SWAPPED fields exchanged. Both lie before any quoted field."""
    fields = line.split(",")
    first, second = SWAPPED
    fields[first], fields[second] = fields[second], fields[first]
    return ",".join(fields)


def main() -> int:
    ap = argparse.ArgumentParser(description="Copy a run's feed and plant one file with swapped columns.")
    ap.add_argument("--from-run", required=True, help="run whose landing folder is copied, for example drill")
    ap.add_argument("--run", required=True, help="new run name, for example hdrtest")
    ap.add_argument("--headerless", action="store_true", help="also plant the swapped file without its header")
    args = ap.parse_args()
    source, target = LANDING / args.from_run, LANDING / args.run
    if not source.is_dir():
        print(f"STOPPED: source folder not found: {source}")
        return 1
    if target.exists():
        print(f"STOPPED: {target} already exists; choose another run name")
        return 1
    files = sorted(source.glob("events_*.csv"))
    model = next((f for f in files if is_header_line(f.read_bytes().decode("utf-8").splitlines()[0])), None)
    if model is None:
        print(f"STOPPED: no file with a header in {source}")
        return 1
    target.mkdir(parents=True)
    for f in files:
        shutil.copy2(f, target / f.name)
    swapped = [swap_columns(line) for line in model.read_bytes().decode("utf-8").splitlines()]
    (target / PLANTED_NAME).write_bytes(("\n".join(swapped) + "\n").encode("utf-8"))
    planted = [f"{PLANTED_NAME} (with header)"]
    if args.headerless:
        (target / PLANTED_HEADERLESS_NAME).write_bytes(("\n".join(swapped[1:]) + "\n").encode("utf-8"))
        planted.append(f"{PLANTED_HEADERLESS_NAME} (without header)")
    print(f"copied: {len(files)} files from {source.name}/")
    print(f"planted: {', '.join(planted)}; copies of {model.name} with columns "
          f"{SWAPPED[0] + 1} and {SWAPPED[1] + 1} swapped")
    print(f"data lines in each planted file: {len(swapped) - 1}")
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
