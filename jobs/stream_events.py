"""The streaming job: feed files in landing/<run>/ -> PostgreSQL schema kk_<run>.

Started by tools/run_all.py (which also creates the tables), or directly:
    spark-submit /opt/kloudkart/jobs/stream_events.py --run main

It runs until asked to stop: tools/run_all.py stop writes a STOP file in the
run's checkpoint folder and the job stops after its current batch. Every batch
is one transaction (jobs/kloudkart/writer.py), so stopping or killing it at any
moment loses nothing and counts nothing twice.

Each batch prints one line: the batch, its counts and how long it took.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time
import uuid
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.db import connect, schema_for
from kloudkart.parse import to_staging
from kloudkart.pipeline_config import (
    CHECKPOINT_ROOT, LANDING_ROOT, MAX_FILES_PER_TRIGGER, REASONS, STOP_FILE_NAME, TRIGGER_SECONDS,
)
from kloudkart.writer import write_batch

FILE_PATTERN = "events_*.csv"
STOP_POLL_SECONDS = 2
STOP_WAIT_SECONDS = 60           # longest wait for a running batch to finish before stopping


def log(event: str, **fields) -> None:
    """One JSON line on stdout, with a UTC time."""
    fields = {"time": dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds"), "event": event, **fields}
    print(json.dumps(fields, default=str), flush=True)


def stream_id_for(checkpoint: Path) -> str:
    """The id of this checkpoint, created on first start and kept with it."""
    marker = checkpoint / "stream_id"
    if not marker.exists():
        checkpoint.mkdir(parents=True, exist_ok=True)
        marker.write_text(uuid.uuid4().hex)
    return marker.read_text().strip()


def check_database(schema: str) -> str | None:
    """None when the run's tables are ready; otherwise the reason to refuse."""
    with connect(schema) as conn:
        found = conn.execute("select count(*) from information_schema.schemata where schema_name = %s",
                             (schema,)).fetchone()[0]
        if not found:
            return f"schema {schema} does not exist; run tools/run_all.py start"
        codes = {r[0] for r in conn.execute("select reason from reason_codes")}
        if codes != set(REASONS):
            return f"reason codes differ: database only {sorted(codes - set(REASONS))}, job only {sorted(set(REASONS) - codes)}"
        if not conn.execute("select count(*) from product_reference").fetchone()[0]:
            return "product_reference is empty; apply sql/002_product_reference.sql"
    return None


def main() -> int:
    ap = argparse.ArgumentParser(description="Stream feed files into PostgreSQL.")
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

    spark = SparkSession.builder.appName(f"stream_events_{args.run}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    lines = (spark.readStream.format("text")
             .option("pathGlobFilter", FILE_PATTERN)
             .option("maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
             .load(str(inbox))
             .select("value", F.col("_metadata.file_name").alias("file_name"),
                     F.col("_metadata.file_modification_time").alias("file_landed_at")))

    def handle(batch: DataFrame, batch_id: int) -> None:
        began = time.monotonic()
        counts = write_batch(to_staging(batch, stream_id, batch_id), schema, stream_id, batch_id)
        log("batch", run=args.run, batch_id=batch_id, seconds=round(time.monotonic() - began, 3), **counts)

    query = (lines.writeStream.foreachBatch(handle)
             .option("checkpointLocation", str(checkpoint / "spark"))
             .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
             .start())
    log("started", run=args.run, schema=schema, stream_id=stream_id, inbox=str(inbox))
    while query.isActive:
        if stop_file.exists():
            log("stopping", reason="stop file found")
            deadline = time.monotonic() + STOP_WAIT_SECONDS
            while query.status["isTriggerActive"] and time.monotonic() < deadline:
                time.sleep(0.2)
            query.stop()
            stop_file.unlink()
            break
        time.sleep(STOP_POLL_SECONDS)
    error = query.exception()
    log("stopped", error=str(error) if error else None)
    spark.stop()
    return 1 if error else 0


if __name__ == "__main__":
    sys.exit(main())
