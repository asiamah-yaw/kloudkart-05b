"""One load-test step: drive the feed at a target rate and measure freshness.

Run on the host from the repository root, with the stack up, one step at a time:
    python tools/load_test.py --rate 80 --minutes 3 --run-number 1
    python tools/load_test.py --rate 80 --minutes 3 --run-number 1 --engine plain

For the step it:
1. creates landing/<prefix>_r<rate>_<n>/ and starts the job on that run (its own schema);
   the prefix is "load" for the Spark job and "plain" for the plain-Python engine,
   so each step of each engine starts cold, with its own folder and schema;
2. runs the generator with --rate <rate> --minutes <minutes> into that folder and
   keeps its last lines, including the rate it reports as achieved (events per second);
3. waits until every landed file is processed (or WAIT_AFTER_SECONDS pass);
4. reads landed-to-queryable for every file of the step from the database;
5. stops the job and writes reports/<prefix>_r<rate>_run<n>.txt, which states the
   container's CPU and memory limits read from inside it.
Standard library only; refuses to overwrite a report.
"""
from __future__ import annotations

import argparse
import datetime as dt
import math
import re
import subprocess
import sys
import time

from stack import FRESHNESS_TARGET_SECONDS, REPO, compose, psql_rows

PREFIXES = {"spark": "load", "plain": "plain"}   # run and report name prefix per engine
WAIT_AFTER_SECONDS = 300
POLL_SECONDS = 5


def nearest_rank(values: list[float], percentile: int) -> float:
    return values[max(0, math.ceil(percentile / 100 * len(values)) - 1)]


def run_tool(*args: str) -> str:
    """Run one of the host tools and return its output; stop on failure."""
    done = subprocess.run([sys.executable, *args], cwd=REPO, capture_output=True, text=True)
    if done.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed: {(done.stdout + done.stderr).strip()[-300:]}")
    return done.stdout


def container_limits() -> str:
    """CPU and memory limits as the spark container itself reports them."""
    cpu = compose("exec", "-T", "spark", "cat", "/sys/fs/cgroup/cpu.max").stdout.decode().split()
    mem = int(compose("exec", "-T", "spark", "cat", "/sys/fs/cgroup/memory.max").stdout.decode().strip())
    return f"{int(cpu[0]) / int(cpu[1]):g} CPUs, {mem / 1024 ** 3:g} GiB"


def main() -> int:
    ap = argparse.ArgumentParser(description="One load-test step at a target rate.")
    ap.add_argument("--rate", type=int, required=True, help="events per second asked of the generator")
    ap.add_argument("--minutes", type=float, required=True)
    ap.add_argument("--run-number", type=int, required=True)
    ap.add_argument("--engine", choices=tuple(PREFIXES), default="spark")
    args = ap.parse_args()
    prefix = PREFIXES[args.engine]
    run = f"{prefix}_r{args.rate}_{args.run_number}"
    report = REPO / "reports" / f"{prefix}_r{args.rate}_run{args.run_number}.txt"
    if report.exists() or (REPO / "landing" / run).exists():
        print(f"STOPPED: {report.name} or landing/{run} already exists; use the next --run-number")
        return 1
    (REPO / "landing" / run).mkdir(parents=True)
    try:
        limits = container_limits()
        run_tool("tools/run_all.py", "start", "--run", run, "--engine", args.engine)
        started = dt.datetime.now(dt.timezone.utc)
        generator = subprocess.run(
            [sys.executable, "-X", "utf8", "event_generator.py", "--cohort", "cohort_1", "--out", f"landing/{run}",
             "--rate", str(args.rate), "--minutes", str(args.minutes)],
            cwd=REPO, capture_output=True, text=True)
        generated_at = dt.datetime.now(dt.timezone.utc)
        achieved = re.search(r"achieved ([\d,.]+) events/s", generator.stdout)
        written = re.search(r"(\d+) file\(s\), (\d+) row\(s\) written", generator.stdout)
        landed = {p.name for p in (REPO / "landing" / run).glob("events_*.csv")}
        deadline = time.monotonic() + WAIT_AFTER_SECONDS
        while time.monotonic() < deadline:
            done = {r[0] for r in psql_rows(f"kk_{run}", "select distinct file_name from batch_files")}
            if landed <= done:
                break
            time.sleep(POLL_SECONDS)
        drained_at = dt.datetime.now(dt.timezone.utc)
        rows = psql_rows(f"kk_{run}", "select extract(epoch from landed_to_queryable)::float8, data_lines "
                                      "from batch_files")
        batch = psql_rows(f"kk_{run}", "select count(*), max(lines_staged) from batch_log")
        run_tool("tools/run_all.py", "stop", "--run", run)
    except RuntimeError as error:
        print(f"STOPPED: {error}")
        return 1

    seconds = sorted(float(r[0]) for r in rows)
    lines = [
        f"# report: {report.stem}",
        f"# started (UTC): {started.isoformat(timespec='seconds')}",
        f"# command: python tools/load_test.py --rate {args.rate} --minutes {args.minutes} "
        f"--run-number {args.run_number} --engine {args.engine}",
        f"# engine: {args.engine}; started cold (new folder, schema and job for this step)",
        f"# container limits (read inside spark): {limits}",
        f"# run: {run}; generator finished {generated_at.isoformat(timespec='seconds')}, "
        f"all files processed by {drained_at.isoformat(timespec='seconds')}",
        "",
        f"rate asked: {args.rate} events/s",
        f"rate achieved (generator's own figure): {achieved.group(1) if achieved else 'not reported'} events/s",
        f"written by the generator: {written.group(1) + ' files, ' + written.group(2) + ' rows' if written else 'not reported'}",
        f"files processed: {len(seconds)} of {len(landed)}; batches: {batch[0][0]}; largest batch: {batch[0][1]} lines",
    ]
    if seconds:
        over = sum(s > FRESHNESS_TARGET_SECONDS for s in seconds)
        lines += [
            f"landed-to-queryable seconds: median {nearest_rank(seconds, 50):.1f}, p95 {nearest_rank(seconds, 95):.1f}, "
            f"worst {seconds[-1]:.1f}",
            f"files over {FRESHNESS_TARGET_SECONDS} s: {over} of {len(seconds)}",
            f"freshness held for every file: {'YES' if not over and len(seconds) == len(landed) else 'NO'}",
        ]
    lines += ["", "generator output (last lines):"] + [f"  {x}" for x in generator.stdout.strip().splitlines()[-4:]]
    report.write_bytes(("\n".join(lines) + "\n").encode("utf-8"))
    print(f"wrote reports/{report.name}")
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
