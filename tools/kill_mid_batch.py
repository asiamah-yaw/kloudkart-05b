"""Drill 1: kill the Spark container while a batch is in flight, and record when.

Run from the repository root on the host, before or after the job starts (it waits):
    python tools/kill_mid_batch.py --run drill3

It watches the run and, the moment a batch has been planned but not finished, runs
"docker compose kill spark". For the Spark engine, planned is offsets/N in the
checkpoint and finished is commits/N; for the plain engine (no checkpoint), they are
the "planned" and "batch" lines of checkpoints/<run>/job.log. It then looks again: if
the batch finished before the kill landed, it says so, so a kill is never reported
as mid-batch when it was not. Every kill is written to
checkpoints/<run>/kill.log with its UTC time and the batch number. It never
touches the checkpoint, the database or the feed. Standard library only.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time

from stack import REPO, compose

POLL_SECONDS = 0.05
GIVE_UP_SECONDS = 600


def numbers(run: str, kind: str) -> set[int]:
    """Batch numbers planned ("offsets") or finished ("commits") so far, from the
    Spark checkpoint if the run has one, otherwise from the plain engine's job.log."""
    folder = REPO / "checkpoints" / run / "spark" / kind
    if (REPO / "checkpoints" / run / "spark").is_dir():
        return {int(p.name) for p in folder.glob("*") if p.name.isdigit()} if folder.is_dir() else set()
    event = {"offsets": "planned", "commits": "batch"}[kind]
    log = REPO / "checkpoints" / run / "job.log"
    found = set()
    for line in (log.read_text(encoding="utf-8").splitlines() if log.is_file() else []):
        try:
            record = json.loads(line)
        except ValueError:
            continue          # a line still being written
        if record.get("event") == event:
            found.add(record["batch_id"])
    return found


def stopped(reason: str) -> int:
    print(f"STOPPED: {reason}")
    return 1


def main() -> int:
    ap = argparse.ArgumentParser(description="Kill the Spark container while a batch is in flight.")
    ap.add_argument("--run", required=True)
    ap.add_argument("--after-batch", type=int, default=3,
                    help="only kill a batch numbered above this, so the job is running steadily first")
    args = ap.parse_args()
    deadline = time.monotonic() + GIVE_UP_SECONDS
    print(f"waiting for a batch above {args.after_batch} to be planned and not yet finished")
    while time.monotonic() < deadline:
        planned, finished = numbers(args.run, "offsets"), numbers(args.run, "commits")
        in_flight = sorted(n for n in planned - finished if n > args.after_batch)
        if in_flight:
            batch = in_flight[0]
            seen = dt.datetime.now(dt.timezone.utc)
            compose("kill", "spark")
            killed = dt.datetime.now(dt.timezone.utc)
            finished_before_kill = batch in numbers(args.run, "commits")
            line = {"time": killed.isoformat(timespec="milliseconds"),
                    "in_flight_seen": seen.isoformat(timespec="milliseconds"),
                    "batch": batch, "finished_before_kill": finished_before_kill}
            with open(REPO / "checkpoints" / args.run / "kill.log", "a", encoding="utf-8", newline="\n") as log:
                log.write(json.dumps(line) + "\n")
            print(json.dumps(line))
            if finished_before_kill:
                return stopped(f"batch {batch} finished before the kill landed; not a mid-batch kill")
            print(f"killed the Spark container with batch {batch} planned and not finished")
            print("DONE")
            return 0
        time.sleep(POLL_SECONDS)
    return stopped(f"no batch above {args.after_batch} was in flight within {GIVE_UP_SECONDS} s")


if __name__ == "__main__":
    sys.exit(main())
