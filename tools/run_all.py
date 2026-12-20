"""The orchestrator: start, check and stop the streaming pipeline for one run.

Run on the host from the repository root, with the stack up:
    python tools/run_all.py start  --run main   # checks, creates tables, starts the job, waits for it
    python tools/run_all.py start  --run x --engine plain   # the plain-Python engine (ADR-004)
    python tools/run_all.py start  --run kafka --source kafka   # the Spark job on the Kafka topic (ADR-007)
    python tools/run_all.py status --run main   # healthy, stuck or stopped, with the evidence
    python tools/run_all.py stop   --run main   # asks the job to stop after its current batch

A run reads landing/<run>/ (where the generator for that run writes, with
--out landing/<run>), or with --source kafka the topic, keeps its checkpoint in
checkpoints/<run>/ and writes the database schema kk_<run>. status counts waiting
files in landing/<run>/ only, so for a Kafka run it shows batches but not a backlog. The job's log is checkpoints/<run>/job.log.
Every command ends with DONE, or STOPPED and the reason. Standard library only.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time

from freshness_watch import CHECK_SECONDS
from stack import FILE_PATTERN, FRESHNESS_TARGET_SECONDS, REPO, clock_skew_seconds, compose, job_processes, psql_rows, psql_script, running_services

REQUIRED_SQL = ("001_tables.sql", "002_product_reference.sql", "003_process_batch.sql")
CONTAINER_JOBS = "/opt/kloudkart/jobs"
CONTAINER_CHECKPOINTS = "/opt/kloudkart/checkpoints"
START_WAIT_SECONDS = 120
STOP_WAIT_SECONDS = 90
MAX_CLOCK_SKEW_SECONDS = 1.0     # the 30 s freshness figure is only as good as the clocks
STUCK_AFTER_SECONDS = FRESHNESS_TARGET_SECONDS   # same bar as the freshness alert: a file waiting longer is stuck
WATCHER_ABSENT_AFTER_SECONDS = 4 * CHECK_SECONDS  # no watcher check for 4 intervals: no watcher is running


def sql_files() -> list:
    """Every sql/NNN_*.sql file, in name order: a later file (a scoreboard change) runs last."""
    return sorted((REPO / "sql").glob("[0-9][0-9][0-9]_*.sql"))


def stopped(reason: str) -> int:
    """Print the neutral stop line and return a failing exit code."""
    print(f"STOPPED: {reason}")
    return 1


def append_run_log(run: str, name: str, **fields) -> None:
    """Append one JSON line, with the UTC time, to checkpoints/<run>/<name>: status.log
    (every status check, so a drill's detection time is read from a log, not remembered)
    and clock.log (the clock check at every start)."""
    folder = REPO / "checkpoints" / run
    folder.mkdir(parents=True, exist_ok=True)
    line = {"time": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), **fields}
    with open(folder / name, "a", encoding="utf-8", newline="\n") as log:
        log.write(json.dumps(line) + "\n")


def append_status_log(run: str, **fields) -> None:
    append_run_log(run, "status.log", **fields)


def watcher_line(run: str) -> str:
    """Whether a freshness watcher has checked this run recently, from its own log."""
    log = REPO / "checkpoints" / run / "freshness.log"
    lines = log.read_text(encoding="utf-8").splitlines() if log.is_file() else []
    last = json.loads(lines[-1])["time"] if lines else None
    age = (dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(last)).total_seconds() if last else None
    if age is not None and age <= WATCHER_ABSENT_AFTER_SECONDS:
        return f"freshness watcher: running (last check {age:.0f} s ago)"
    return (f"freshness watcher: WARNING, none has checked run {run} in the last {WATCHER_ABSENT_AFTER_SECONDS} s; "
            f"start it: python tools/freshness_watch.py --run {run}")


def schema_for(run: str) -> str:
    """Same rule as jobs/kloudkart/db.py: run 'main' -> schema 'kk_main'."""
    return f"kk_{run}"


def preconditions(run: str, source: str) -> str | None:
    """None when the stack and folders are ready; otherwise the reason to refuse."""
    missing = {"db", "spark"} - running_services()
    if missing:
        return f"services not running: {sorted(missing)}; run docker compose up -d"
    if source == "kafka" and "redpanda" not in running_services():
        return "the redpanda broker is not running; run docker compose --profile kafka up -d"
    for name in REQUIRED_SQL:
        if not (REPO / "sql" / name).is_file():
            return f"sql/{name} not found"
    if source == "folder" and not (REPO / "landing" / run).is_dir():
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


ENGINE_COMMANDS = {
    "spark": f"spark-submit {CONTAINER_JOBS}/stream_events.py",
    "plain": f"python3 {CONTAINER_JOBS}/poll_events.py",
}


def start(run: str, engine: str, source: str) -> int:
    if source == "kafka" and engine != "spark":
        return stopped("--source kafka runs the Spark job only; leave out --engine plain")
    refusal = preconditions(run, source)
    if refusal:
        return stopped(refusal)
    if job_processes(run):
        return stopped(f"a job for run {run} is already running; only one writer at a time")
    for service in ("db", "spark"):
        skew = clock_skew_seconds(service)
        print(f"clock: {service} container minus host = {skew:+.3f} s")
        append_run_log(run, "clock.log", service=service, container_minus_host_s=round(skew, 3),
                       limit_s=MAX_CLOCK_SKEW_SECONDS, engine=engine)
        if abs(skew) > MAX_CLOCK_SKEW_SECONDS:
            return stopped(f"{service} clock differs from the host by {skew:+.3f} s (limit {MAX_CLOCK_SKEW_SECONDS} s)")
    schema = schema_for(run)
    for path in sql_files():
        psql_script(schema, path.read_text(encoding="utf-8"))
        print(f"applied sql/{path.name} to schema {schema}")
    folder = f"{CONTAINER_CHECKPOINTS}/{run}"
    log_start = log_size(run)
    source_option = " --source kafka" if source == "kafka" else ""
    command = (f"mkdir -p {folder} && exec {ENGINE_COMMANDS[engine]} --run {run}{source_option} "
               f">> {folder}/job.log 2>> {folder}/job.err")
    compose("exec", "-d", "spark", "sh", "-c", command)
    deadline = time.monotonic() + START_WAIT_SECONDS
    while time.monotonic() < deadline:
        event = last_log_event(run, log_start)
        if event and event.get("event") in ("started", "batch"):
            print(f"job started: stream {event.get('stream_id', '(see job.log)')}, log checkpoints/{run}/job.log")
            print(watcher_line(run))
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
    landed = sorted(p.name for p in (REPO / "landing" / run).glob(FILE_PATTERN))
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
    if planned is None and finished is None:
        print("checkpoint: no Spark checkpoint (plain engine, or no batch planned yet)")
    else:
        print(f"checkpoint: last batch planned {planned}, last batch finished {finished}"
              + (" (one batch in flight or interrupted)" if planned != finished else ""))
    print(f"last 5 minutes: {fresh[0][0]} files, worst landed-to-queryable {fresh[0][1]} s"
          f" (target {FRESHNESS_TARGET_SECONDS} s)")
    if not alive:
        state = "STOPPED (no job process)"
    elif oldest_wait > STUCK_AFTER_SECONDS:
        state = f"STUCK (a landed file has waited more than {STUCK_AFTER_SECONDS} s)"
    else:
        state = "HEALTHY"
    print(f"state: {state}")
    watcher = watcher_line(run)
    print(watcher)
    append_status_log(run, state=state.split(" ")[0], waiting=len(waiting), oldest_waiting_s=round(oldest_wait, 1),
                      watcher=watcher.startswith("freshness watcher: running"))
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
    ap.add_argument("--engine", choices=tuple(ENGINE_COMMANDS), default="spark",
                    help="for start: the Spark job (default) or the plain-Python engine")
    ap.add_argument("--source", choices=("folder", "kafka"), default="folder",
                    help="for start: landing/<run>/ (default) or the Kafka topic (Spark job only)")
    args = ap.parse_args()
    if not args.run.replace("_", "").isalnum() or not args.run.islower():
        return stopped(f"run name must be lower-case letters, digits or _: {args.run!r}")
    try:
        if args.command == "start":
            return start(args.run, args.engine, args.source)
        return {"status": status, "stop": stop}[args.command](args.run)
    except RuntimeError as error:
        if args.command == "status":
            append_status_log(args.run, state="STOPPED", reason=str(error)[:200])
        return stopped(str(error))


if __name__ == "__main__":
    sys.exit(main())
