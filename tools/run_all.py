"""The orchestrator: start, check and stop the streaming pipeline for one run.

Run on the host from the repository root, with the stack up:
    python tools/run_all.py start  --run main   # checks, creates tables, starts the job, waits for it
    python tools/run_all.py status --run main   # healthy, stuck or stopped, with the evidence
    python tools/run_all.py stop   --run main   # asks the job to stop after its current batch

A run reads landing/<run>/ (where the generator for that run writes, with
--out landing/<run>), keeps its checkpoint in checkpoints/<run>/ and writes the
database schema kk_<run>. The job's log is checkpoints/<run>/job.log.
Every command ends with DONE, or STOPPED and the reason. Standard library only.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time

from stack import REPO, clock_skew_seconds, compose, job_processes, psql_rows, psql_script, running_services

REQUIRED_SQL = ("001_tables.sql", "002_product_reference.sql", "003_process_batch.sql")
CONTAINER_JOBS = "/opt/kloudkart/jobs"
CONTAINER_CHECKPOINTS = "/opt/kloudkart/checkpoints"
START_WAIT_SECONDS = 120
STOP_WAIT_SECONDS = 90
MAX_CLOCK_SKEW_SECONDS = 1.0     # the 30 s freshness figure is only as good as the clocks
FRESHNESS_TARGET_SECONDS = 30
STUCK_AFTER_SECONDS = 60          # a landed file still unprocessed after this means stuck


def sql_files() -> list:
    """Every sql/NNN_*.sql file, in name order: a later file (a scoreboard change) runs last."""
    return sorted((REPO / "sql").glob("[0-9][0-9][0-9]_*.sql"))


def stopped(reason: str) -> int:
    """Print the neutral stop line and return a failing exit code."""
    print(f"STOPPED: {reason}")
    return 1


def schema_for(run: str) -> str:
    """Same rule as jobs/kloudkart/db.py: run 'main' -> schema 'kk_main'."""
    return f"kk_{run}"


def preconditions(run: str) -> str | None:
    """None when the stack and folders are ready; otherwise the reason to refuse."""
    missing = {"db", "spark"} - running_services()
    if missing:
        return f"services not running: {sorted(missing)}; run docker compose up -d"
    for name in REQUIRED_SQL:
        if not (REPO / "sql" / name).is_file():
            return f"sql/{name} not found"
    if not (REPO / "landing" / run).is_dir():
        return f"landing/{run} does not exist; start the generator with --out landing/{run} first"
    return None


def log_size(run: str) -> int:
    """Current size of checkpoints/<run>/job.log in bytes (0 if absent)."""
    log = REPO / "checkpoints" / run / "job.log"
    return log.stat().st_size if log.is_file() else 0


def last_log_event(run: str, since_byte: int) -> dict | None:
    """The last JSON line written to checkpoints/<run>/job.log after since_byte, if any."""
    log = REPO / "checkpoints" / run / "job.log"
    if not log.is_file():
        return None
    with open(log, "rb") as handle:
        handle.seek(since_byte)
        text = handle.read().decode("utf-8", errors="replace")
    for line in reversed(text.splitlines()):
        if line.startswith("{"):
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                continue
    return None


def start(run: str) -> int:
    refusal = preconditions(run)
    if refusal:
        return stopped(refusal)
    if job_processes(run):
        return stopped(f"a job for run {run} is already running; only one writer at a time")
    for service in ("db", "spark"):
        skew = clock_skew_seconds(service)
        print(f"clock: {service} container minus host = {skew:+.3f} s")
        if abs(skew) > MAX_CLOCK_SKEW_SECONDS:
            return stopped(f"{service} clock differs from the host by {skew:+.3f} s (limit {MAX_CLOCK_SKEW_SECONDS} s)")
    schema = schema_for(run)
    for path in sql_files():
        psql_script(schema, path.read_text(encoding="utf-8"))
        print(f"applied sql/{path.name} to schema {schema}")
    folder = f"{CONTAINER_CHECKPOINTS}/{run}"
    log_start = log_size(run)
    command = (f"mkdir -p {folder} && exec spark-submit {CONTAINER_JOBS}/stream_events.py --run {run} "
               f">> {folder}/job.log 2>> {folder}/job.err")
    compose("exec", "-d", "spark", "sh", "-c", command)
    deadline = time.monotonic() + START_WAIT_SECONDS
    while time.monotonic() < deadline:
        event = last_log_event(run, log_start)
        if event and event.get("event") in ("started", "batch"):
            print(f"job started: stream {event.get('stream_id', '(see job.log)')}, log checkpoints/{run}/job.log")
            print("DONE")
            return 0
        if event and event.get("event") in ("refused", "stopped"):
            return stopped(f"job {event['event']}: {event.get('reason') or event.get('error')}")
        time.sleep(2)
    return stopped(f"job did not report started within {START_WAIT_SECONDS} s; see checkpoints/{run}/job.err")


def last_spark_number(run: str, kind: str) -> int | None:
    """Highest batch number in the checkpoint's offsets/ (planned) or commits/ (finished) folder."""
    folder = REPO / "checkpoints" / run / "spark" / kind
    numbers = [int(p.name) for p in folder.glob("*") if p.name.isdigit()] if folder.is_dir() else []
    return max(numbers, default=None)


def status(run: str) -> int:
    schema = schema_for(run)
    alive = job_processes(run)
    landed = sorted(p.name for p in (REPO / "landing" / run).glob("events_*.csv"))
    done = {r[0] for r in psql_rows(schema, "select distinct file_name from batch_files")}
    waiting = [n for n in landed if n not in done]
    now = dt.datetime.now(dt.timezone.utc).timestamp()
    oldest_wait = max((now - (REPO / "landing" / run / n).stat().st_mtime for n in waiting), default=0.0)
    last = psql_rows(schema, "select batch_id, committed_at, extract(epoch from now() - committed_at)::int "
                             "from batch_log order by committed_at desc limit 1")
    fresh = psql_rows(schema, "select count(*), coalesce(max(extract(epoch from landed_to_queryable)), 0)::numeric(10,1) "
                              "from batch_files where committed_at > now() - interval '5 minutes'")
    print(f"job processes running: {alive}")
    print(f"files landed: {len(landed)}; processed: {len(landed) - len(waiting)}; waiting: {len(waiting)}"
          f" (oldest waiting {oldest_wait:.0f} s)")
    print(f"last batch in the database: {last[0] if last else 'none yet'} (batch id, committed at, seconds ago)")
    planned, finished = last_spark_number(run, "offsets"), last_spark_number(run, "commits")
    print(f"checkpoint: last batch planned {planned}, last batch finished {finished}"
          + (" (one batch in flight or interrupted)" if planned is not None and planned != finished else ""))
    print(f"last 5 minutes: {fresh[0][0]} files, worst landed-to-queryable {fresh[0][1]} s"
          f" (target {FRESHNESS_TARGET_SECONDS} s)")
    if not alive:
        print("state: STOPPED (no job process)")
    elif oldest_wait > STUCK_AFTER_SECONDS:
        print(f"state: STUCK (a landed file has waited more than {STUCK_AFTER_SECONDS} s)")
    else:
        print("state: HEALTHY")
    print("DONE")
    return 0


def stop(run: str) -> int:
    if not job_processes(run):
        return stopped(f"no job for run {run} is running")
    folder = f"{CONTAINER_CHECKPOINTS}/{run}"
    compose("exec", "-T", "spark", "sh", "-c", f"touch {folder}/STOP")
    deadline = time.monotonic() + STOP_WAIT_SECONDS
    while time.monotonic() < deadline:
        if not job_processes(run):
            print(f"job for run {run} stopped after its current batch")
            print("DONE")
            return 0
        time.sleep(2)
    return stopped(f"job still running after {STOP_WAIT_SECONDS} s; see checkpoints/{run}/job.log")


def main() -> int:
    ap = argparse.ArgumentParser(description="Start, check or stop the streaming pipeline for one run.")
    ap.add_argument("command", choices=("start", "status", "stop"))
    ap.add_argument("--run", required=True, help="run name: lower-case letters, digits or _")
    args = ap.parse_args()
    if not args.run.replace("_", "").isalnum() or not args.run.islower():
        return stopped(f"run name must be lower-case letters, digits or _: {args.run!r}")
    try:
        return {"start": start, "status": status, "stop": stop}[args.command](args.run)
    except RuntimeError as error:
        return stopped(str(error))


if __name__ == "__main__":
    sys.exit(main())
