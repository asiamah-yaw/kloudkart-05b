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
3. waits until every landed file is processed, or WAIT_AFTER_SECONDS pass; a step
   that times out says so in its report ("drain: TIMED OUT");
4. reads landed-to-queryable for every file of the step from the database;
5. stops the job (also when the step fails) and writes reports/<prefix>_r<rate>_run<n>.txt,
   which states the container's CPU and memory limits read from inside it.
Standard library only; refuses to overwrite a report. If a step fails after the
generator has written files, landing/<run>/ and schema kk_<run> are kept as evidence
and the next step needs the next --run-number; an empty folder is removed.
"""
from __future__ import annotations

import argparse
import datetime as dt
import math
import re
import subprocess
import sys
import time
from dataclasses import dataclass

from stack import FRESHNESS_TARGET_SECONDS, REPO, compose, psql_rows

PREFIXES = {"spark": "load", "plain": "plain"}   # run and report name prefix per engine
WAIT_AFTER_SECONDS = 300
POLL_SECONDS = 5
KEPT_UP_SHARE = 0.95   # the generator kept up if it achieved at least this share of the rate asked

# Landed-to-queryable for every file of the step, and its line count.
FILE_TIMES_SQL = """
    select extract(epoch from landed_to_queryable)::float8, data_lines
    from batch_files
"""
BATCH_SUMMARY_SQL = "select count(*), max(lines_staged) from batch_log"

# Inside the spark container, where jobs/ is mounted at CONTAINER_JOBS: the limits as the
# job reports see them (jobs/kloudkart/report.py).
CONTAINER_JOBS = "/opt/kloudkart/jobs"
LIMITS_PROBE = "from kloudkart.report import container_limits; print(container_limits())"


@dataclass
class GeneratorResult:
    """What event_generator.py says it did, read from the summary lines it prints."""
    achieved: float | None      # events per second, None if the line was not printed
    files: int | None
    rows: int | None


def parse_generator_output(stdout: str) -> GeneratorResult:
    """Read the achieved rate and the files and rows written from the generator's summary.

    The generator prints "achieved <rate> events/s against a target of ..." and
    "<files> file(s), <rows> row(s) written."; a missing line gives None.
    """
    achieved = re.search(r"achieved ([\d,.]+) events/s", stdout)
    written = re.search(r"(\d+) file\(s\), (\d+) row\(s\) written", stdout)
    return GeneratorResult(
        achieved=float(achieved.group(1).replace(",", "")) if achieved else None,
        files=int(written.group(1)) if written else None,
        rows=int(written.group(2)) if written else None,
    )


def nearest_rank(values: list[float], percentile: int) -> float:
    """Nearest-rank percentile of values, which must be sorted and not empty."""
    if not values:
        raise ValueError("nearest_rank needs at least one value")
    return values[max(0, math.ceil(percentile / 100 * len(values)) - 1)]


def run_tool(*args: str) -> str:
    """Run one of the host tools and return its output; stop on failure."""
    done = subprocess.run([sys.executable, *args], cwd=REPO, capture_output=True, text=True)
    if done.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed: {(done.stdout + done.stderr).strip()[-300:]}")
    return done.stdout


def container_limits() -> str:
    """CPU and memory limits as the spark container itself reports them (cgroup v2 or v1)."""
    probe = compose("exec", "-T", "-e", f"PYTHONPATH={CONTAINER_JOBS}", "spark", "python3", "-c", LIMITS_PROBE)
    return probe.stdout.decode().strip()


def stop_job(run: str) -> None:
    """Stop the step's job; a failure to stop is printed, not raised, so it cannot hide the first error."""
    try:
        run_tool("tools/run_all.py", "stop", "--run", run)
    except RuntimeError as error:
        print(f"WARNING: could not stop the job for run {run}: {error}")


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
    landing = REPO / "landing" / run
    landing.mkdir(parents=True)
    job_started = False
    try:
        limits = container_limits()
        run_tool("tools/run_all.py", "start", "--run", run, "--engine", args.engine)
        job_started = True
        started = dt.datetime.now(dt.timezone.utc)
        generator = subprocess.run(
            [sys.executable, "-X", "utf8", "event_generator.py", "--cohort", "cohort_1", "--out", f"landing/{run}",
             "--rate", str(args.rate), "--minutes", str(args.minutes)],
            cwd=REPO, capture_output=True, text=True)
        generated_at = dt.datetime.now(dt.timezone.utc)
        result = parse_generator_output(generator.stdout)
        landed = {p.name for p in landing.glob("events_*.csv")}
        drained = False
        deadline = time.monotonic() + WAIT_AFTER_SECONDS
        while time.monotonic() < deadline:
            done = {r[0] for r in psql_rows(f"kk_{run}", "select distinct file_name from batch_files")}
            if landed <= done:
                drained = True
                break
            time.sleep(POLL_SECONDS)
        drained_at = dt.datetime.now(dt.timezone.utc)
        rows = psql_rows(f"kk_{run}", FILE_TIMES_SQL)
        batch_count, largest_batch = psql_rows(f"kk_{run}", BATCH_SUMMARY_SQL)[0]
    except RuntimeError as error:
        print(f"STOPPED: {error}")
        return 1
    finally:
        if job_started:
            stop_job(run)
        if not any(landing.iterdir()):
            landing.rmdir()

    seconds = sorted(float(r[0]) for r in rows)
    if drained:
        drain_line = f"drain: complete, all files processed by {drained_at.isoformat(timespec='seconds')}"
    else:
        drain_line = (f"drain: TIMED OUT after {WAIT_AFTER_SECONDS} s at {drained_at.isoformat(timespec='seconds')}; "
                      f"{len(seconds)} of {len(landed)} files processed, the figures below cover only those")
    if result.achieved is None:
        kept_up = "not reported"
    elif result.achieved >= KEPT_UP_SHARE * args.rate:
        kept_up = f"YES ({result.achieved:g} of {args.rate} events/s asked)"
    else:
        kept_up = f"NO ({result.achieved:g} of {args.rate} events/s asked): the generator was the bottleneck"
    lines = [
        f"# report: {report.stem}",
        f"# started (UTC): {started.isoformat(timespec='seconds')}",
        f"# command: python tools/load_test.py --rate {args.rate} --minutes {args.minutes} "
        f"--run-number {args.run_number} --engine {args.engine}",
        f"# engine: {args.engine}; started cold (new folder, schema and job for this step)",
        f"# container limits (read inside spark): {limits}",
        f"# run: {run}; generator finished {generated_at.isoformat(timespec='seconds')}",
        "",
        drain_line,
        f"rate asked: {args.rate} events/s",
        f"rate achieved (generator's own figure): "
        f"{f'{result.achieved:,g}' if result.achieved is not None else 'not reported'} events/s",
        f"generator kept up (at least {KEPT_UP_SHARE:.0%} of the rate asked): {kept_up}",
        f"written by the generator: "
        f"{f'{result.files} files, {result.rows} rows' if result.files is not None else 'not reported'}",
        f"files processed: {len(seconds)} of {len(landed)}; batches: {batch_count}; "
        f"largest batch: {f'{largest_batch} lines' if int(batch_count) else 'none (no batch ran)'}",
    ]
    if seconds:
        over = sum(s > FRESHNESS_TARGET_SECONDS for s in seconds)
        lines += [
            f"landed-to-queryable seconds: median {nearest_rank(seconds, 50):.1f}, "
            f"p95 {nearest_rank(seconds, 95):.1f}, "
            f"worst {seconds[-1]:.1f}",
            f"files over {FRESHNESS_TARGET_SECONDS} s: {over} of {len(seconds)}",
            f"freshness held for every file: {'YES' if not over and len(seconds) == len(landed) else 'NO'}",
        ]
    lines += ["", "generator output (last lines, its own wording; whether it kept up is stated above):"]
    lines += [f"  {x}" for x in generator.stdout.strip().splitlines()[-4:]]
    report.write_bytes(("\n".join(lines) + "\n").encode("utf-8"))
    print(f"wrote reports/{report.name}")
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
