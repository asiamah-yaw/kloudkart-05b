"""Write one micro-batch to PostgreSQL, exactly once, in a single transaction.

Shared by both engines: the Spark job (jobs/kloudkart/writer.py collects the
batch's rows) and the plain-Python engine (jobs/poll_events.py builds them).

Inside one transaction: the batch's rows go into staging_events (COPY), then
process_batch moves them into raw_events, quarantine and the scoreboard, logs
the batch and its files, and the transaction commits. If the job dies before the
commit, nothing of the batch is visible and the batch is redone on restart. If it
dies after the commit, the redo finds the batch in batch_log and changes nothing.
Either way each line is counted once.

The header contract is applied here: when a file's header is not the documented
columns in order, every row of that file is set aside as header_mismatch, and the
batch's log line names the file and the first column that differs.
"""
from __future__ import annotations

import datetime as dt
import time

from kloudkart.db import connect
from kloudkart.feed_contract import header_difference
from kloudkart.pipeline_config import HEADER_MISMATCH, LATE_THRESHOLD_SECONDS

STAGING_COLUMNS = (
    "stream_id", "batch_id", "line_id", "file_name", "file_landed_at", "is_header", "raw_line",
    "reason", "event_id", "event_time", "session_id", "customer_id", "product_id", "category",
    "kind", "quantity", "quantity_invalid", "unit_price_ghs", "price_converted", "price_unusable",
    "device", "city", "extra_columns", "content_hash", "event_key",
)
FILE_INDEX = STAGING_COLUMNS.index("file_name")
HEADER_INDEX = STAGING_COLUMNS.index("is_header")
LINE_INDEX = STAGING_COLUMNS.index("raw_line")
REASON_INDEX = STAGING_COLUMNS.index("reason")


def header_mismatches(rows: list[tuple]) -> dict[str, str]:
    """File name -> first difference, for every file whose header breaks the contract."""
    found = {row[FILE_INDEX]: header_difference(row[LINE_INDEX]) for row in rows if row[HEADER_INDEX]}
    return {name: difference for name, difference in found.items() if difference}


def staging_tuple(row: tuple, mismatched: dict[str, str]) -> tuple:
    """The row as written to staging; a data row of a mismatched file gets header_mismatch."""
    if row[HEADER_INDEX] or row[FILE_INDEX] not in mismatched:
        return row
    values = list(row)
    values[REASON_INDEX] = HEADER_MISMATCH
    return tuple(values)


def write_rows(rows: list[tuple], schema: str, stream_id: str, batch_id: int,
               started: dt.datetime) -> dict:
    """Stage and process one batch's rows; returns process_batch's counts and step times.

    started is when the batch began (it is stored in batch_log)."""
    mismatched = header_mismatches(rows)
    timings = {}
    with connect(schema) as conn:
        with conn.cursor() as cur:
            clock = time.monotonic()
            with cur.copy(f"copy staging_events ({', '.join(STAGING_COLUMNS)}) from stdin") as copy:
                for row in rows:
                    copy.write_row(staging_tuple(row, mismatched))
            timings["copy_s"] = round(time.monotonic() - clock, 3)
            clock = time.monotonic()
            cur.execute("select * from process_batch(%s, %s, %s, %s)",
                        (stream_id, batch_id, LATE_THRESHOLD_SECONDS, started))
            names = [d.name for d in cur.description]
            result = dict(zip(names, cur.fetchone()))
            timings["database_s"] = round(time.monotonic() - clock, 3)
        conn.commit()
    extra = {"header_mismatch": mismatched} if mismatched else {}
    return {**result, **timings, "lines": len(rows), **extra}
