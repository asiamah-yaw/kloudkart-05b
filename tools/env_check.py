"""Record the lab environment from real output into reports/env_check.txt.

Run from the repository root on the host, with the stack up:
    python tools/env_check.py

Each line is PASS, FAIL or INFO; the last line is ALL PASSED or "N FAILED".
It refuses to overwrite an earlier report, so no run replaces another.
It never reads .env and never prints an environment value: docker inspect is
asked for named fields only, and the database check prints "connected" only.
"""
from __future__ import annotations

import datetime as dt
import os
import platform
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
REPORT = REPO / "reports" / "env_check.txt"
SPARK_CONTAINER = "kloudkart-05b-spark-1"
DB_CONTAINER = "kloudkart_analytics"
EXPECTED_NANO_CPUS = 2_000_000_000          # cpus: 2
EXPECTED_MEMORY_BYTES = 4 * 1024 ** 3       # mem_limit: 4g is 4 GiB


def run(args: list[str]) -> tuple[int, str]:
    """Run a command from the repository root; return its exit code and output."""
    done = subprocess.run(args, cwd=REPO, capture_output=True, text=True)
    return done.returncode, (done.stdout + done.stderr).strip()


def in_service(service: str, command: str) -> tuple[int, str]:
    """Run a shell command inside a compose service (no terminal attached)."""
    return run(["docker", "compose", "exec", "-T", service, "sh", "-c", command])


def check(label: str, result: tuple[int, str], expected: str) -> tuple[bool, str]:
    """PASS when the command succeeded and its output contains the expected text."""
    code, text = result
    ok = code == 0 and expected in text
    return ok, f"{'PASS' if ok else 'FAIL'}  {label}: {text}"


def main() -> int:
    if REPORT.exists():
        print(f"STOPPED: {REPORT.relative_to(REPO)} exists; rename it first so no run is overwritten")
        return 1

    _, vm = run(["docker", "info", "--format", "{{.NCPU}} CPUs, {{.MemTotal}} bytes"])
    _, limits = run(["docker", "inspect", "--format",
                     "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", SPARK_CONTAINER])
    header = [
        "# Environment check",
        f"# Run at (UTC): {dt.datetime.now(dt.timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}",
        "# Command: python tools/env_check.py (host, repository root)",
        f"# Host: {platform.platform()}; CPU: {platform.processor()}; logical processors: {os.cpu_count()}",
        f"# Docker Desktop VM: {vm}",
        f"# Spark container limits (NanoCpus, memory bytes): {limits}",
        "",
    ]

    results = []
    nano, _, memory = limits.partition(" ")
    ok = nano == str(EXPECTED_NANO_CPUS) and memory == str(EXPECTED_MEMORY_BYTES)
    results.append((ok, f"{'PASS' if ok else 'FAIL'}  Spark limits are 2 CPUs and 4 GiB: {limits}"))

    results.append(check("Spark version", in_service(
        "spark", "spark-submit --version 2>&1 | grep -m1 'version [0-9]'"), "4.1.3"))
    results.append(check("Java version", in_service("spark", "java -version 2>&1 | head -1"), '"17'))
    results.append(check("Python in Spark container", in_service("spark", "python3 --version"), "Python 3"))
    results.append(check("psycopg version", in_service(
        "spark", "python3 -c 'import psycopg; print(psycopg.__version__)'"), "3.3.6"))
    results.append(check("PostgreSQL JDBC driver", in_service(
        "spark", "ls /opt/spark/jars | grep -E '^(postgresql|spark-sql-kafka|kafka-clients)'"),
        "postgresql-42.7.13.jar"))
    results.append(check("Spark container user", in_service("spark", "id"), "(spark)"))
    for folder in ("landing", "checkpoints"):
        probe = f"/opt/kloudkart/{folder}/.write_probe"
        results.append(check(f"{folder}/ writable by the Spark user", in_service(
            "spark", f"touch {probe} && rm {probe} && echo writable"), "writable"))
    results.append(check("jobs/ mounted and readable", in_service(
        "spark", "test -r /opt/kloudkart/jobs/.gitkeep && echo readable"), "readable"))
    results.append(check("Spark container reaches PostgreSQL with the .env credentials", in_service(
        "spark", "python3 -c \"import psycopg; psycopg.connect('').close(); print('connected')\""),
        "connected"))
    results.append(check("PostgreSQL server version", in_service(
        "db", 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "show server_version"'), "16."))

    info = [
        f"INFO  Docker Engine: {run(['docker', 'version', '--format', '{{.Server.Version}}'])[1]}",
        f"INFO  Docker Compose: {run(['docker', 'compose', 'version', '--short'])[1]}",
        f"INFO  Host Python: {platform.python_version()}",
    ]
    for name in (SPARK_CONTAINER, DB_CONTAINER):
        _, ports = run(["docker", "inspect", "--format", "{{json .HostConfig.PortBindings}}", name])
        info.append(f"INFO  Published ports of {name} (empty HostIp means all interfaces): {ports}")

    failed = sum(1 for ok, _ in results if not ok)
    lines = header + [line for _, line in results] + info
    lines.append("ALL PASSED" if failed == 0 else f"{failed} FAILED")

    REPORT.parent.mkdir(exist_ok=True)
    REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(lines))
    print(f"Report: {REPORT.relative_to(REPO)}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
