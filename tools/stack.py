"""Small helpers for the host tools: run a command in a compose service, query the database.

Nothing here reads .env or prints an environment value. psql runs inside the db
container as the database's own user, over its local socket, so no password is
passed anywhere.
"""
from __future__ import annotations

import datetime as dt
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "jobs"))
# The feed's file pattern and the freshness bar, defined once in the job's config (standard library only) and
# shared by the job, its reports and every host tool.
from kloudkart.pipeline_config import FILE_PATTERN, FRESHNESS_TARGET_SECONDS  # noqa: E402,F401
PSQL = 'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'


def compose(*args: str, stdin: bytes | None = None, check: bool = True) -> subprocess.CompletedProcess:
    """docker compose <args> from the repository root; output captured as bytes."""
    done = subprocess.run(["docker", "compose", *args], cwd=REPO, input=stdin, capture_output=True)
    if check and done.returncode != 0:
        raise RuntimeError(f"docker compose {args[0]} failed: {done.stderr.decode(errors='replace').strip()[-400:]}")
    return done


def running_services() -> set[str]:
    """Names of the compose services that are running now."""
    out = compose("ps", "--status", "running", "--services").stdout.decode()
    return {line.strip() for line in out.splitlines() if line.strip()}


def psql_script(schema: str, sql: str) -> None:
    """Run SQL in the db container with search_path set to the run's schema."""
    prefix = f"create schema if not exists {schema};\nset search_path to {schema};\n"
    compose("exec", "-T", "db", "sh", "-c", PSQL, stdin=(prefix + sql).encode("utf-8"))


def psql_rows(schema: str, query: str) -> list[list[str]]:
    """Rows of a query (tab-separated, unaligned) from the run's schema."""
    sql = f"set search_path to {schema};\n{query};\n"
    out = compose("exec", "-T", "db", "sh", "-c", PSQL + " -tA -F '\t'", stdin=sql.encode("utf-8")).stdout
    return [line.split("\t") for line in out.decode("utf-8").splitlines() if line]


def container_epoch(service: str) -> float:
    """The service's clock as seconds since 1970 (UTC)."""
    return float(compose("exec", "-T", service, "date", "+%s.%N").stdout.decode().strip())


def clock_skew_seconds(service: str) -> float:
    """Container clock minus host clock, in seconds (positive: container ahead)."""
    before = dt.datetime.now(dt.timezone.utc).timestamp()
    theirs = container_epoch(service)
    after = dt.datetime.now(dt.timezone.utc).timestamp()
    return theirs - (before + after) / 2


# Runs inside the spark container: counts the jobs for one run, of either engine.
# Spark: the JVM process (spark-submit) whose arguments are
# "<...>/stream_events.py --run <run>"; the Python child that spark-submit starts
# is not counted, so one running job counts as 1. Plain: the python process whose
# arguments are "<...>/poll_events.py --run <run>".
JOB_PROBE = """
import pathlib, sys
run = sys.argv[1].encode()
count = 0
for path in pathlib.Path('/proc').glob('[0-9]*/cmdline'):
    try:
        args = path.read_bytes().split(b'\\0')
    except OSError:
        continue
    is_jvm = args[0].endswith(b'java')
    for i, arg in enumerate(args[:-2]):
        script = arg.rsplit(b'/', 1)[-1]
        if args[i + 1] != b'--run' or args[i + 2] != run:
            continue
        if (is_jvm and script == b'stream_events.py') or (not is_jvm and script == b'poll_events.py'):
            count += 1
print(count)
"""


def job_processes(run: str) -> int:
    """How many streaming jobs for this run are alive in the spark container."""
    out = compose("exec", "-T", "spark", "python3", "-c", JOB_PROBE, run).stdout.decode().strip()
    return int(out)
