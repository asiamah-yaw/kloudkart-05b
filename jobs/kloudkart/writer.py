"""The Spark job's side of the write: collect a micro-batch and hand it to staging.py.

Rows reach the database through the driver (collect), not over JDBC: this keeps
staging and processing in one transaction (decisions/ADR-001). The cost is that
every row passes through one Python process; the load test measures it.
"""
from __future__ import annotations

import datetime as dt
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pathlib import Path

from kloudkart.parse_plain import staging_text
from kloudkart.settle import landed_at
from kloudkart.staging import STAGING_COLUMNS, write_rows

TIMESTAMP_COLUMNS = ("file_landed_at", "event_time")
ISO_WITH_OFFSET = "yyyy-MM-dd HH:mm:ss.SSSXXX"   # explicit offset: no time-zone guessing on either side


FILE_INDEX = STAGING_COLUMNS.index("file_name")
LANDED_INDEX = STAGING_COLUMNS.index("file_landed_at")


def with_landing_time(row: tuple, landed: dict[str, str]) -> tuple:
    values = list(row)
    values[LANDED_INDEX] = landed[row[FILE_INDEX]]
    return tuple(values)


def write_batch(staged: DataFrame, schema: str, stream_id: str, batch_id: int, inbox: Path | None) -> dict:
    """Collect, stage and process one batch; returns the counts and the time of each step.

    Folder source: Spark reads the settled copies in ready/ (kloudkart/settle.py); each row's
    landing time is replaced by the original file's, read from inbox, the landing folder.
    Kafka source (inbox None): each row keeps its message's timestamp as its landing time."""
    started = dt.datetime.now(dt.timezone.utc)
    clock = time.monotonic()
    columns = [F.date_format(c, ISO_WITH_OFFSET).alias(c) if c in TIMESTAMP_COLUMNS else F.col(c)
               for c in STAGING_COLUMNS]
    rows = [tuple(row) for row in staged.select(*columns).collect()]
    if inbox is not None:
        landed = {name: staging_text(landed_at(inbox / name)) for name in {row[FILE_INDEX] for row in rows}}
        rows = [with_landing_time(row, landed) for row in rows]
    spark_s = round(time.monotonic() - clock, 3)
    return {**write_rows(rows, schema, stream_id, batch_id, started), "spark_s": spark_s}
