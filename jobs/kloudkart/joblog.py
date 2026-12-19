"""What both engines share outside the data: the job's log line and its stream id.

Spark (jobs/stream_events.py) and the plain-Python engine (jobs/poll_events.py)
write the same JSON lines, so tools/run_all.py and tools/load_test.py read
either one the same way.
"""
from __future__ import annotations

import datetime as dt
import json
import uuid
from pathlib import Path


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
