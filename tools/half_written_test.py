"""Test F-12: what the job does with a file it can see before the file is complete.

The generator copies about 2% of its files into place instead of renaming them
(event_generator.py, shutil.copyfile), so a reader can list such a file while it
is still being written. This tool forces that case and makes it last: it writes
one file under its final name in two halves, GAP seconds apart, long enough for
the job to poll the folder at least once in between. It checks the job was running
through the gap and prints how many batches it committed then (0 with the settle
rule, which waits for the file to stop changing). Then reconcile.py shows whether
every line of the file reached the database. Run on the host, from the
repository root, with the job already running on the run:
    python tools/run_all.py start --run halfw
    python tools/half_written_test.py --from-run drill --run halfw

The written file is a copy of the source run's first file. It only reads the
source run's folder and writes one new file. Standard library only.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time

from stack import REPO, job_processes, psql_rows  # also puts jobs/ on the path
from kloudkart.pipeline_config import SETTLE_SECONDS, TRIGGER_SECONDS  # noqa: E402

LANDING = REPO / "landing"
# Longer than one trigger, so the job polls at least once while the file is half
# written; shorter than SETTLE_SECONDS, the longest pause the settle rule covers.
GAP_SECONDS = (TRIGGER_SECONDS + SETTLE_SECONDS) / 2


def committed_batches(run: str) -> int:
    """How many batches the job has committed for the run so far."""
    return int(psql_rows(f"kk_{run}", "select count(*) from batch_log")[0][0])


def write_part(path, lines: list[str]) -> None:
    """Append lines to the file and push them to disk, so the job can see them now."""
    with open(path, "ab") as handle:
        handle.write("".join(line + "\n" for line in lines).encode("utf-8"))
        handle.flush()
        os.fsync(handle.fileno())


def main() -> int:
    ap = argparse.ArgumentParser(description="Write one feed file in two halves, GAP_SECONDS apart.")
    ap.add_argument("--from-run", required=True, help="run whose first file is copied, for example drill")
    ap.add_argument("--run", required=True, help="run the job is reading, for example halfw")
    args = ap.parse_args()
    source, target = LANDING / args.from_run, LANDING / args.run
    files = sorted(source.glob("events_*.csv"))
    if not files:
        print(f"STOPPED: no feed files in {source}")
        return 1
    if not target.is_dir():
        print(f"STOPPED: {target} does not exist; start the job first: python tools/run_all.py start --run {args.run}")
        return 1
    if not job_processes(args.run):
        print(f"STOPPED: no job is running for run {args.run}; start it first")
        return 1
    lines = files[0].read_bytes().decode("utf-8").splitlines()
    name = f"events_000001_{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}.csv"
    path = target / name
    if path.exists():
        print(f"STOPPED: {path} already exists")
        return 1
    half = len(lines) // 2
    batches_before = committed_batches(args.run)
    write_part(path, lines[:half])
    first_at = dt.datetime.now(dt.timezone.utc)
    print(f"{first_at:%H:%M:%S} wrote lines 1 to {half} of {len(lines)} to {name}")
    time.sleep(GAP_SECONDS)
    # The gap only tests something if the job was running through it.
    if not job_processes(args.run):
        print(f"STOPPED: the job for run {args.run} stopped during the gap; the test proves nothing")
        return 1
    batches_during_gap = committed_batches(args.run) - batches_before
    write_part(path, lines[half:])
    print(f"{dt.datetime.now(dt.timezone.utc):%H:%M:%S} wrote lines {half + 1} to {len(lines)} "
          f"({GAP_SECONDS} s later); the file is now complete")
    print(f"job running through the gap: yes; batches committed during the gap: {batches_during_gap} "
          f"(with the settle rule 0 is expected, because the job waits for the file to stop changing; "
          f"without it, 1 or more means the job read the half-written file)")
    print(f"file: {name}, {len(lines)} lines, a copy of {files[0].name}")
    print("next: wait 30 s, then run reconcile for this run")
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
