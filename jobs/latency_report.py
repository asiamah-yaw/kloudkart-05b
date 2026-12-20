"""Landed-to-queryable time per file, measured from a real run's own records.

Runs in the Spark container through the report saver, for a time window:
    python tools/save_report.py --name latency_live --run 1 latency_report.py \
        --run live --since 2026-12-19T14:00:00Z --until 2026-12-19T14:13:00Z

Landed = the file's modification time on disk, as the job read it (the generator
writes under a hidden name and renames, so this is when the file appeared). For a run
on the Kafka topic (ADR-007): the earliest timestamp of the batch_file's messages in
that batch, which is when the generator sent them; the report says which applies.
Queryable = the time process_batch committed the file's batch (recorded just
before the commit; the commit itself follows within the same call).
Reports, for files committed in the window: count, median, 95th percentile,
worst, and how many took longer than the 30 s target; plus the job's own
timing of each batch (Spark, copy, database) from checkpoints/<run>/job.log.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sys

from kloudkart.db import connect, schema_for
from kloudkart.pipeline_config import CHECKPOINT_ROOT, FRESHNESS_TARGET_SECONDS, TRIGGER_SECONDS
from kloudkart.report import environment_lines

PERCENTILE = 95
LANDED_FOLDER = "the file's modification time in the landing folder"
LANDED_KAFKA = "the earliest timestamp of the batch_file's messages in its batch (Kafka topic)"


def nearest_rank(values: list[float], percentile: int) -> float:
    """Nearest-rank percentile of a sorted list."""
    return values[max(0, math.ceil(percentile / 100 * len(values)) - 1)]


def parse_time(text: str) -> dt.datetime:
    """An ISO time; 'Z' accepted for UTC."""
    return dt.datetime.fromisoformat(text.replace("Z", "+00:00"))


def main() -> int:
    ap = argparse.ArgumentParser(description="Landed-to-queryable time for a run.")
    ap.add_argument("--run", required=True)
    ap.add_argument("--since", type=parse_time, required=True, help="window start, ISO UTC")
    ap.add_argument("--until", type=parse_time, required=True, help="window end, ISO UTC")
    args = ap.parse_args()
    schema = schema_for(args.run)
    with connect(schema) as conn:
        rows = conn.execute(
            "select f.file_name, f.batch_id, extract(epoch from f.landed_to_queryable)::float8, f.data_lines "
            "from batch_files f where f.committed_at >= %s and f.committed_at < %s order by f.committed_at",
            (args.since, args.until)).fetchall()
    if not rows:
        print(f"STOPPED: no files committed between {args.since} and {args.until}", file=sys.stderr)
        return 1
    seconds = sorted(r[2] for r in rows)
    over = [r for r in rows if r[2] > FRESHNESS_TARGET_SECONDS]
    batches = {r[1] for r in rows}
    timings = []
    sources = set()
    log = CHECKPOINT_ROOT / args.run / "job.log"
    if log.is_file():
        for line in log.read_text(encoding="utf-8").splitlines():
            event = json.loads(line) if line.startswith("{") else {}
            if event.get("event") == "batch" and event.get("batch_id") in batches and "spark_s" in event:
                timings.append(event)
            if event.get("event") == "started":
                sources.add(event.get("source", "folder"))
    landed = (LANDED_KAFKA if sources == {"kafka"} else LANDED_FOLDER if sources <= {"folder"}
              else "mixed sources in job.log; see each started line")

    print("\n".join(environment_lines()))
    print(f"# run: {args.run}; window (UTC): {args.since.isoformat()} to {args.until.isoformat()}")
    print(f"# trigger interval: {TRIGGER_SECONDS} s; target: {FRESHNESS_TARGET_SECONDS} s from landing to queryable")
    print(f"# landed: {landed}")
    print()
    print(f"files committed in the window: {len(rows)}; batches: {len(batches)}; data lines: {sum(r[3] for r in rows)}")
    print(f"landed-to-queryable seconds: median {nearest_rank(seconds, 50):.1f}, "
          f"p{PERCENTILE} {nearest_rank(seconds, PERCENTILE):.1f}, worst {seconds[-1]:.1f}, best {seconds[0]:.1f}")
    print(f"files over {FRESHNESS_TARGET_SECONDS} s: {len(over)} of {len(rows)}")
    print(f"target met for every file: {'YES' if not over else 'NO'}")
    if timings:
        def mid(key: str) -> float:
            return nearest_rank(sorted(t[key] for t in timings), 50)
        print(f"batch timing from job.log, median seconds: total {mid('seconds'):.2f}, spark {mid('spark_s'):.2f}, "
              f"copy {mid('copy_s'):.3f}, database {mid('database_s'):.3f} ({len(timings)} batches)")
    for name, batch, secs, lines in over[:20]:
        print(f"  over target: {name} batch {batch} {secs:.1f} s ({lines} lines)")
    print()
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
