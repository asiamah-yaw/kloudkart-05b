"""Report text for the container jobs: the environment header and one block per check.

This module only builds text; jobs print it, and tools/save_report.py on the
host writes it to reports/ (with the command, start time and exit code).
The CPU and memory limits are read from the container's own cgroup files, so
every report states the machine it ran on from real values, not from the
compose file.
"""
from __future__ import annotations

import platform
from dataclasses import dataclass, field
from pathlib import Path

CGROUP_CPU_MAX = Path("/sys/fs/cgroup/cpu.max")        # cgroup v2: "<quota> <period>" or "max <period>"
CGROUP_MEMORY_MAX = Path("/sys/fs/cgroup/memory.max")  # cgroup v2: bytes, or "max"
CGROUP_V1_CPU_QUOTA = Path("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")     # cgroup v1: microseconds, -1 = no limit
CGROUP_V1_CPU_PERIOD = Path("/sys/fs/cgroup/cpu/cpu.cfs_period_us")   # cgroup v1: microseconds
CGROUP_V1_MEMORY = Path("/sys/fs/cgroup/memory/memory.limit_in_bytes")  # cgroup v1: bytes
CGROUP_V1_NO_MEMORY_LIMIT = 2 ** 62    # cgroup v1 reports "no limit" as a value near the largest 64-bit number
BYTES_PER_GIB = 1024 ** 3

# The only verdicts a check may give, defined once.
DEFECT = "DEFECT"            # breaks the contract or Nana's numbers if uncaught
PROPERTY = "PROPERTY"        # a fact the pipeline must handle, not an error
DECOY = "DECOY"              # looked wrong, tested, and is not wrong
UNRESOLVED = "UNRESOLVED"    # the documentation does not decide it; goes to an ADR
CLEAN = "CLEAN"              # checked and nothing found
VERDICTS = (DEFECT, PROPERTY, DECOY, UNRESOLVED, CLEAN)


@dataclass
class CheckResult:
    """One check's outcome: what was counted, the rule it was judged by, the verdict.

    lead: stable lead number, for example "L8".
    title: what the check looks at, in a few words.
    rule: the rule written before the data was counted.
    counts: name -> exact count, printed in insertion order.
    verdict: one of VERDICTS.
    notes: extra lines (examples, per-value tables), printed as they are.
    """
    lead: str
    title: str
    rule: str
    counts: dict[str, int]
    verdict: str
    notes: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.verdict not in VERDICTS:
            raise ValueError(f"unknown verdict {self.verdict!r} for {self.lead}")


def _cpu_limit() -> str:
    """CPUs allowed by the container's cgroup (v2, else v1), as text."""
    try:
        quota, period = CGROUP_CPU_MAX.read_text().split()
    except (OSError, ValueError):
        try:
            quota, period = CGROUP_V1_CPU_QUOTA.read_text().strip(), CGROUP_V1_CPU_PERIOD.read_text().strip()
        except OSError:
            return f"not found (neither {CGROUP_CPU_MAX} nor {CGROUP_V1_CPU_QUOTA} is readable)"
        if quota == "-1":
            return "no limit set"
    if quota == "max":
        return "no limit set"
    return f"{int(quota) / int(period):g} CPUs"


def _memory_limit() -> str:
    """Memory allowed by the container's cgroup (v2, else v1), as text in GiB."""
    try:
        raw = CGROUP_MEMORY_MAX.read_text().strip()
    except OSError:
        try:
            raw = CGROUP_V1_MEMORY.read_text().strip()
        except OSError:
            return f"not found (neither {CGROUP_MEMORY_MAX} nor {CGROUP_V1_MEMORY} is readable)"
        if int(raw) >= CGROUP_V1_NO_MEMORY_LIMIT:
            return "no limit set"
    if raw == "max":
        return "no limit set"
    return f"{int(raw) / BYTES_PER_GIB:g} GiB"


def container_limits() -> str:
    """CPU and memory limits on one line, for example "2 CPUs, 4 GiB"."""
    return f"{_cpu_limit()}, {_memory_limit()}"


def environment_lines() -> list[str]:
    """Header lines describing where the job ran, from values read at run time."""
    return [
        f"# container cpu limit: {_cpu_limit()}",
        f"# container memory limit: {_memory_limit()}",
        f"# container python: {platform.python_version()}",
    ]


def render_check(result: CheckResult) -> list[str]:
    """Text block for one check: verdict line, rule, counts, then notes."""
    lines = [f"[{result.lead}] {result.title}: {result.verdict}", f"  rule: {result.rule}"]
    lines += [f"  {name}: {value}" for name, value in result.counts.items()]
    lines += [f"  {note}" for note in result.notes]
    return lines


def render_summary(results: list[CheckResult]) -> list[str]:
    """One line per check, then the number of checks per verdict."""
    lines = ["SUMMARY"]
    lines += [f"  {r.lead:<4} {r.verdict:<10} {r.title}" for r in results]
    for verdict in VERDICTS:
        lines.append(f"  {verdict.lower()}: {sum(r.verdict == verdict for r in results)}")
    return lines
