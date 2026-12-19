"""Run a job in the Spark container and save what it prints as a report file.

Run from the repository root on the host, with the stack up:
    python tools/save_report.py --name feed_profile --run 1 profile_feed.py
    python tools/save_report.py --name <name> --run <N> [--runner spark-submit] <job> [job args]

What it does, in order:
1. Refuses to start if reports/<name>_run<N>.txt already exists, naming that
   file and its time, so no run ever replaces another.
2. Runs the job inside the "spark" service with "docker compose exec -T", so no
   terminal is attached and no carriage returns are added to the output.
3. Keeps the two output streams apart: what the job prints (stdout) is the
   report; Spark and Python messages (stderr) go to
   reports/logs/<name>_run<N>.stderr.log.
4. On empty output or output that is not valid UTF-8, it saves no report, keeps
   the stderr log and prints STOPPED with the reason.
5. Otherwise it writes the report, also when the job exits non-zero (a check
   that FAILs is evidence and is kept, never hidden), then prints STOPPED with
   the exit code. It writes the report as UTF-8 without a byte-order mark and with
   LF line endings, under a header giving the command, start time, exit code
   and the host's Python version. The job adds its own facts, such as the CPU
   and memory limits it reads inside the container.

It never reads .env and never prints an environment value. Standard library only.
"""
from __future__ import annotations

import argparse
import datetime as dt
import platform
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
REPORTS_DIR = REPO / "reports"
LOGS_DIR = REPORTS_DIR / "logs"
JOBS_DIR = REPO / "jobs"
CONTAINER_JOBS_DIR = "/opt/kloudkart/jobs"
SPARK_SERVICE = "spark"
RUNNERS = ("python3", "spark-submit")


def parse_args() -> argparse.Namespace:
    """Read the report name, run number, runner, job file and the job's own arguments."""
    ap = argparse.ArgumentParser(description="Run a container job and save its output as a report.")
    ap.add_argument("--name", required=True, help="report name, for example feed_profile")
    ap.add_argument("--run", type=int, required=True, help="run number; the report is <name>_run<N>.txt")
    ap.add_argument("--runner", choices=RUNNERS, default="python3",
                    help="python3 for plain Python jobs (default), spark-submit for Spark jobs")
    ap.add_argument("job", help="job file inside jobs/, for example profile_feed.py")
    ap.add_argument("job_args", nargs=argparse.REMAINDER, help="arguments passed on to the job")
    args = ap.parse_args()
    if args.run < 1:
        ap.error("--run must be 1 or more")
    return args


def stopped(reason: str) -> int:
    """Print the neutral stop line and return a failing exit code."""
    print(f"STOPPED: {reason}")
    return 1


def main() -> int:
    args = parse_args()
    stem = f"{args.name}_run{args.run}"
    report_path = REPORTS_DIR / f"{stem}.txt"
    stderr_path = LOGS_DIR / f"{stem}.stderr.log"

    # Preconditions, checked before anything runs or is written.
    if not (REPO / "docker-compose.yml").is_file():
        return stopped(f"docker-compose.yml not found in {REPO}")
    if not (JOBS_DIR / args.job).is_file():
        return stopped(f"job file not found: jobs/{args.job}")
    for existing in (report_path, stderr_path):
        if existing.exists():
            when = dt.datetime.fromtimestamp(existing.stat().st_mtime).isoformat(timespec="seconds")
            return stopped(f"{existing.relative_to(REPO).as_posix()} already exists "
                           f"(written {when}); use the next --run number")

    command = ["docker", "compose", "exec", "-T", "-e", "PYTHONIOENCODING=utf-8",
               SPARK_SERVICE, args.runner, f"{CONTAINER_JOBS_DIR}/{args.job}", *args.job_args]
    started = dt.datetime.now(dt.timezone.utc)
    done = subprocess.run(command, cwd=REPO, capture_output=True)

    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    with open(stderr_path, "xb") as handle:
        handle.write(done.stderr.replace(b"\r\n", b"\n"))

    try:
        body = done.stdout.decode("utf-8").replace("\r\n", "\n")
    except UnicodeDecodeError as error:
        return stopped(f"job output is not valid UTF-8 at byte {error.start}; no report saved")
    if not body.strip():
        return stopped("job printed nothing; no report saved")

    header = [
        f"# report: {stem}",
        f"# started (UTC): {started.isoformat(timespec='seconds')}",
        f"# command: {' '.join(command)}",
        f"# exit code: {done.returncode}",
        f"# host python: {platform.python_version()}",
        "",
    ]
    text = "\n".join(header) + body
    if not text.endswith("\n"):
        text += "\n"
    with open(report_path, "xb") as handle:
        handle.write(text.encode("utf-8"))
    print(f"wrote {report_path.relative_to(REPO).as_posix()}")
    if done.returncode != 0:
        return stopped(f"job exit code {done.returncode}: the report records a failure; "
                       f"see it and {stderr_path.relative_to(REPO).as_posix()}")
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
