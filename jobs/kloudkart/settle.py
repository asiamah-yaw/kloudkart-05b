"""Read a feed file only once it has settled: unchanged for SETTLE_SECONDS (F-12).

The generator delivers some files by copying them into place, so a reader can
list a file while it is still being written. Both engines read a file only once
its modification time is at least SETTLE_SECONDS old; a file still being written
keeps moving its modification time forward, so it is left for a later poll.

- The plain engine (jobs/poll_events.py) applies the rule when it lists the folder.
- Spark lists a file once and never reads it again, so the rule cannot be applied
  inside a batch. Instead the Spark job runs a Settler thread that copies each
  settled file into checkpoints/<run>/ready/, under a temporary name first and then
  renamed, so Spark only ever sees complete files. Landed-to-queryable is still
  timed from the file in the landing folder (landed_at).
  The feed files themselves are never moved or changed.

What this does not cover: a writer that pauses for longer than SETTLE_SECONDS in
the middle of a file. reconcile.py's "data lines per file" check catches that case.
No pyspark here.
"""
from __future__ import annotations

import datetime as dt
import shutil
import threading
import time
from pathlib import Path

from kloudkart.joblog import log
from kloudkart.pipeline_config import FILE_PATTERN, SETTLE_SECONDS

SETTLER_POLL_SECONDS = 1


def landed_at(path: Path) -> dt.datetime:
    """When a file landed: its modification time in the landing folder, to the
    millisecond, as Spark reports it. Both engines take it from the landing folder,
    never from the copy in ready/, whose time the Docker mount keeps only to the second."""
    landed_ms = path.stat().st_mtime_ns // 1_000_000
    return dt.datetime.fromtimestamp(0, dt.timezone.utc) + dt.timedelta(milliseconds=landed_ms)


def settled_waiting(inbox: Path, done: set[str], now: float | None = None) -> list[Path]:
    """Files in inbox that are not done and have settled, oldest first."""
    now = time.time() if now is None else now
    found = []
    for path in inbox.glob(FILE_PATTERN):
        if path.name in done:
            continue
        try:
            stat = path.stat()
        except FileNotFoundError:
            continue
        if now - stat.st_mtime >= SETTLE_SECONDS:
            found.append((stat.st_mtime_ns, path.name, path))
    return [path for _, _, path in sorted(found)]


class Settler(threading.Thread):
    """Copies settled files from the landing folder into the folder Spark reads."""

    def __init__(self, inbox: Path, ready: Path, already_processed: set[str], run: str):
        super().__init__(name="settler", daemon=True)
        self.inbox, self.ready, self.run_name = inbox, ready, run
        self.already_processed = already_processed   # files committed before this start: never copied again
        self.halt = threading.Event()
        self.error: str | None = None

    def copy_one(self, path: Path) -> None:
        temporary = self.ready / f".copying-{path.name}"   # a leading dot: Spark ignores it
        shutil.copy2(path, temporary)                     # copy2 keeps the modification time
        temporary.replace(self.ready / path.name)         # rename: Spark sees the whole file or nothing

    def run(self) -> None:   # threading.Thread's entry point
        try:
            while not self.halt.is_set():
                done = self.already_processed | {p.name for p in self.ready.glob(FILE_PATTERN)}
                for path in settled_waiting(self.inbox, done):
                    self.copy_one(path)
                self.halt.wait(SETTLER_POLL_SECONDS)
        except Exception as error:  # the job checks is_alive() and stops, so status shows STOPPED
            self.error = f"{type(error).__name__}: {error}"
            log("settler_stopped", run=self.run_name, error=self.error)
