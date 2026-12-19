"""The plain-Python engine: the simpler design ADR-004 measures against Spark.

One Python process, no Spark. Every TRIGGER_SECONDS it lists landing/<run>/,
takes the files not yet recorded in batch_files (oldest first, at most
MAX_FILES_PER_TRIGGER), parses them with the same rules as the Spark job
(jobs/kloudkart/parse_plain.py) and writes them through the same transaction and
the same SQL (jobs/kloudkart/staging.py, sql/003_process_batch.sql). Which files
are done is recorded in the database in that same transaction, so a kill at any
moment loses nothing and counts nothing twice; no checkpoint folder is needed.

Started by tools/run_all.py start --run <run> --engine plain, in the spark
container, so it runs under the same 2 CPUs and 4 GiB as the Spark job. It writes
the same JSON log lines as the Spark job and stops on the same STOP file.
"""
from __future__ import annotations

import argparse
import datetime as dt
import re
import sys
import time

from kloudkart.db import check_database, connect, processed_files, schema_for
from kloudkart.joblog import log, stream_id_for
from kloudkart.parse_plain import staging_row
from kloudkart.pipeline_config import (
    CHECKPOINT_ROOT, LANDING_ROOT, MAX_FILES_PER_TRIGGER, STOP_FILE_NAME, TRIGGER_SECONDS,
)
from kloudkart.settle import landed_at, settled_waiting
from kloudkart.staging import write_rows

LINE_BREAK = re.compile(r"\r\n|\r|\n")   # the line breaks Spark's text source splits on
UTC = dt.timezone.utc


def file_lines(text: str) -> list[str]:
    """A file's lines as Spark's text source returns them: no empty line after the last break."""
    lines = LINE_BREAK.split(text)
    return lines[:-1] if lines and lines[-1] == "" else lines


def next_batch_id(schema: str, stream_id: str) -> int:
    """One more than the last batch this stream committed (0 for the first)."""
    with connect(schema) as conn:
        last = conn.execute("select max(batch_id) from batch_log where stream_id = %s", (stream_id,)).fetchone()[0]
    return 0 if last is None else last + 1


def build_rows(paths: list, stream_id: str, batch_id: int) -> list[tuple]:
    """Every line of the batch's files as staging rows."""
    rows, line_id = [], 0
    for path in paths:
        landed = landed_at(path)
        for line in file_lines(path.read_bytes().decode("utf-8")):
            rows.append(staging_row(line, path.name, landed, stream_id, batch_id, line_id))
            line_id += 1
    return rows


def poll(inbox, schema: str, stream_id: str, stop_file, run: str) -> None:
    """Process waiting files every TRIGGER_SECONDS until the STOP file appears."""
    done = processed_files(schema)
    batch_id = next_batch_id(schema, stream_id)
    while not stop_file.exists():
        began = time.monotonic()
        waiting = settled_waiting(inbox, done)[:MAX_FILES_PER_TRIGGER]   # complete files only (F-12)
        if waiting:
            started = dt.datetime.now(UTC)
            # like Spark's offsets/N: the batch is planned before any row is read
            log("planned", run=run, batch_id=batch_id, files=len(waiting))
            rows = build_rows(waiting, stream_id, batch_id)
            parse_s = round(time.monotonic() - began, 3)
            counts = write_rows(rows, schema, stream_id, batch_id, started)
            done.update(p.name for p in waiting)
            log("batch", run=run, batch_id=batch_id, seconds=round(time.monotonic() - began, 3),
                parse_s=parse_s, **counts)
            batch_id += 1
        time.sleep(max(0.0, TRIGGER_SECONDS - (time.monotonic() - began)))


def main() -> int:
    ap = argparse.ArgumentParser(description="Poll feed files into PostgreSQL with plain Python.")
    ap.add_argument("--run", required=True, help="run name: reads landing/<run>/, writes schema kk_<run>")
    args = ap.parse_args()
    schema = schema_for(args.run)
    inbox = LANDING_ROOT / args.run
    checkpoint = CHECKPOINT_ROOT / args.run
    if not inbox.is_dir():
        log("refused", reason=f"landing folder not found: {inbox}")
        return 1
    refusal = check_database(schema)
    if refusal:
        log("refused", reason=refusal)
        return 1
    stream_id = stream_id_for(checkpoint)
    stop_file = checkpoint / STOP_FILE_NAME
    log("started", run=args.run, schema=schema, stream_id=stream_id, inbox=str(inbox), engine="plain")
    try:
        poll(inbox, schema, stream_id, stop_file, args.run)
    except Exception as error:  # logged like the Spark job's query exception, then the process ends
        log("stopped", error=f"{type(error).__name__}: {error}")
        return 1
    log("stopping", reason="stop file found")
    stop_file.unlink()
    log("stopped", error=None)
    return 0


if __name__ == "__main__":
    sys.exit(main())
