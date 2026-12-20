"""The streaming job: feed files in landing/<run>/, or the Kafka topic -> PostgreSQL schema kk_<run>.

Started by tools/run_all.py (which also creates the tables), or directly:
    spark-submit /opt/kloudkart/jobs/stream_events.py --run main
    spark-submit /opt/kloudkart/jobs/stream_events.py --run kafka --source kafka

With --source kafka the job reads the topic instead of a folder (ADR-007): one message
is one line, its batch_file header is the file name, and its timestamp is the landing
time. Everything after reading (to_staging, the writer, process_batch) is the same.

Spark reads checkpoints/<run>/ready/, not the landing folder: a Settler thread
copies each file there once it has settled (kloudkart/settle.py, F-12), so Spark
never reads a half-written file. It runs until asked to stop: tools/run_all.py stop writes a STOP file in the
run's checkpoint folder and the job stops after its current batch. Every batch
is one transaction (jobs/kloudkart/writer.py), so stopping or killing it at any
moment loses nothing and counts nothing twice.

Each batch prints one line: the batch, its counts and how long it took.
"""
from __future__ import annotations

import argparse
import sys
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.db import check_database, processed_files, schema_for
from kloudkart.joblog import log, stream_id_for
from kloudkart.parse import to_staging
from kloudkart.settle import Settler
from kloudkart.pipeline_config import (
    BATCH_FILE_HEADER, CHECKPOINT_ROOT, FILE_PATTERN, KAFKA_BOOTSTRAP, KAFKA_TOPIC, LANDING_ROOT,
    MAX_FILES_PER_TRIGGER, NO_BATCH_FILE, STOP_FILE_NAME, TRIGGER_SECONDS,
)
from kloudkart.writer import write_batch

STOP_POLL_SECONDS = 2
STOP_WAIT_SECONDS = 60           # longest wait for a running batch to finish before stopping


def source_folder(checkpoint, inbox):
    """The folder Spark reads: ready/ (settled copies, F-12), except for a run whose Spark
    checkpoint already holds files read straight from the landing folder. Spark refuses to
    resume a checkpoint on a different folder, so such a run, started before the settle
    rule, keeps reading its landing folder. Decided from the checkpoint's own record of
    every file it read (spark/sources/0/), not from anything this job wrote."""
    sources = checkpoint / "spark" / "sources" / "0"
    landing_prefix = f'"path":"file://{inbox.as_posix()}/'
    for entry in (sources.iterdir() if sources.is_dir() else []):
        if entry.is_file() and landing_prefix in entry.read_text(encoding="utf-8", errors="replace"):
            return inbox
    ready = checkpoint / "ready"
    ready.mkdir(parents=True, exist_ok=True)
    return ready


def topic_lines(spark: SparkSession) -> DataFrame:
    """One row per message, shaped like a line read from a file: the value as the text line,
    the batch_file header as the file name, the message's timestamp as the landing time.
    The topic carries no header lines and the messages are complete, so no settle rule."""
    batch_file = F.try_element_at(F.filter("headers", lambda h: h["key"] == BATCH_FILE_HEADER), F.lit(1))
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("includeHeaders", "true")
            .load()
            .select(F.col("value").cast("string").alias("value"),
                    F.coalesce(batch_file["value"].cast("string"), F.lit(NO_BATCH_FILE)).alias("file_name"),
                    F.col("timestamp").alias("file_landed_at")))


def main() -> int:
    ap = argparse.ArgumentParser(description="Stream feed files, or the Kafka topic, into PostgreSQL.")
    ap.add_argument("--run", required=True, help="run name: reads landing/<run>/, writes schema kk_<run>")
    ap.add_argument("--source", choices=("folder", "kafka"), default="folder",
                    help=f"folder: landing/<run>/ (default); kafka: the topic {KAFKA_TOPIC}")
    args = ap.parse_args()
    schema = schema_for(args.run)
    inbox = LANDING_ROOT / args.run
    checkpoint = CHECKPOINT_ROOT / args.run
    if args.source == "folder" and not inbox.is_dir():
        log("refused", reason=f"landing folder not found: {inbox}")
        return 1
    refusal = check_database(schema)
    if refusal:
        log("refused", reason=refusal)
        return 1
    stream_id = stream_id_for(checkpoint)
    stop_file = checkpoint / STOP_FILE_NAME
    source = source_folder(checkpoint, inbox) if args.source == "folder" else None
    settler = None
    if source is not None and source != inbox:
        settler = Settler(inbox, source, processed_files(schema), args.run)
        settler.start()

    spark = SparkSession.builder.appName(f"stream_events_{args.run}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    if args.source == "kafka":
        lines = topic_lines(spark)
    else:
        lines = (spark.readStream.format("text")
                 .option("pathGlobFilter", FILE_PATTERN)
                 .option("maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
                 .load(str(source))
                 .select("value", F.col("_metadata.file_name").alias("file_name"),
                         F.col("_metadata.file_modification_time").alias("file_landed_at")))
    landing_files = inbox if args.source == "folder" else None   # Kafka: the message timestamp is kept

    def handle(batch: DataFrame, batch_id: int) -> None:
        began = time.monotonic()
        counts = write_batch(to_staging(batch, stream_id, batch_id), schema, stream_id, batch_id, landing_files)
        log("batch", run=args.run, batch_id=batch_id, seconds=round(time.monotonic() - began, 3), **counts)

    query = (lines.writeStream.foreachBatch(handle)
             .option("checkpointLocation", str(checkpoint / "spark"))
             .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
             .start())
    log("started", run=args.run, schema=schema, stream_id=stream_id, source=args.source,
        inbox=str(inbox) if args.source == "folder" else None,
        reads=str(source) if args.source == "folder" else f"topic {KAFKA_TOPIC}", settle_rule=settler is not None)
    while query.isActive:
        if settler is not None and not settler.is_alive():   # no new files would reach Spark: stop, so status says STOPPED
            query.stop()
            break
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
    if settler is not None:
        error = error or settler.error or (None if settler.is_alive() else "settler thread ended")
        settler.halt.set()
    log("stopped", error=str(error) if error else None)
    spark.stop()
    return 1 if error else 0


if __name__ == "__main__":
    sys.exit(main())
