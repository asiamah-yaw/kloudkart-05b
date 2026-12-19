"""Write one micro-batch to PostgreSQL, exactly once, in a single transaction.

Inside one transaction: the batch's raw lines go into staging_events (COPY), then
process_batch moves them into raw_events, quarantine and the scoreboard and logs
the batch, then the transaction commits. If the job dies before the commit,
nothing of the batch is visible and Spark replays it on restart. If it dies after
the commit but before Spark records the batch as done, the replay finds the batch
in batch_log and changes nothing. Either way each line is counted once.

Rows reach the database through the driver (toLocalIterator), not over JDBC:
this keeps staging and processing in one transaction. The cost, measured in the
load test, is that every row passes through one Python process.
"""
from __future__ import annotations

import datetime as dt
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from kloudkart.db import connect
from kloudkart.pipeline_config import LATE_THRESHOLD_SECONDS

TIMESTAMP_COLUMNS = ("file_landed_at", "event_time")
ISO_WITH_OFFSET = "yyyy-MM-dd HH:mm:ss.SSSXXX"   # explicit offset: no time-zone guessing on either side

STAGING_COLUMNS = (
    "stream_id", "batch_id", "line_id", "file_name", "file_landed_at", "is_header", "raw_line",
    "reason", "event_id", "event_time", "session_id", "customer_id", "product_id", "category",
    "kind", "quantity", "quantity_invalid", "unit_price_ghs", "price_converted", "price_unusable",
    "device", "city", "extra_columns", "content_hash", "event_key",
)


def write_batch(staged: DataFrame, schema: str, stream_id: str, batch_id: int) -> dict:
    """Stage and process one batch; returns process_batch's counts and the time of each step."""
    started = dt.datetime.now(dt.timezone.utc)
    clock = time.monotonic()
    columns = [F.date_format(c, ISO_WITH_OFFSET).alias(c) if c in TIMESTAMP_COLUMNS else F.col(c)
               for c in STAGING_COLUMNS]
    rows = staged.select(*columns).collect()
    timings = {"spark_s": round(time.monotonic() - clock, 3)}
    with connect(schema) as conn:
        with conn.cursor() as cur:
            clock = time.monotonic()
            with cur.copy(f"copy staging_events ({', '.join(STAGING_COLUMNS)}) from stdin") as copy:
                for row in rows:
                    copy.write_row(tuple(row))
            timings["copy_s"] = round(time.monotonic() - clock, 3)
            clock = time.monotonic()
            cur.execute("select * from process_batch(%s, %s, %s, %s)",
                        (stream_id, batch_id, LATE_THRESHOLD_SECONDS, started))
            names = [d.name for d in cur.description]
            result = dict(zip(names, cur.fetchone()))
            timings["database_s"] = round(time.monotonic() - clock, 3)
        conn.commit()
    return {**result, **timings, "lines": len(rows)}
