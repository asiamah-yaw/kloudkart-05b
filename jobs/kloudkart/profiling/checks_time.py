"""Event-time checks: formats (L6), lateness against the file time (L7) and
the group late by whole hours (L18). Lateness = file-name time - event time,
in seconds; both are assumed to be UTC (the file name uses the host clock)."""
from __future__ import annotations

import datetime as dt
import math
from collections import Counter, defaultdict

from kloudkart.profiling.feed_reader import Row
from kloudkart.profiling.normalise import TIME_DAY_FIRST, TIME_UNPARSEABLE, parse_event_time
from kloudkart.report import DEFECT, PROPERTY, UNRESOLVED, CheckResult

LATE_REPORT_BUCKET_S = 60       # reporting bucket only; the watermark is decided in an ADR
SECONDS_PER_HOUR = 3600
WHOLE_HOUR_TOLERANCE_S = 60     # within a minute of a whole number of hours
PERCENTILES = (50, 90, 99)


def nearest_rank(sorted_values: list[float], percentile: int) -> float:
    """Nearest-rank percentile of an already sorted list."""
    return sorted_values[max(0, math.ceil(percentile / 100 * len(sorted_values)) - 1)]


def is_whole_hours(lateness_s: float) -> bool:
    """True for lateness of one hour or more within a minute of a whole number of hours."""
    hours = round(lateness_s / SECONDS_PER_HOUR)
    return hours >= 1 and abs(lateness_s - hours * SECONDS_PER_HOUR) <= WHOLE_HOUR_TOLERANCE_S


def check_time_formats(rows: list[Row]) -> CheckResult:
    """L6: rows per time format, unparseable values, ambiguous day-first dates."""
    formats = Counter()
    unparseable = Counter()
    ambiguous = 0
    for row in rows:
        value = row.value("event_time") or ""
        name, _ = parse_event_time(value)
        formats[name] += 1
        if name == TIME_UNPARSEABLE:
            unparseable[value] += 1
        if name == TIME_DAY_FIRST and int(value[:2]) <= 12 and int(value[3:5]) <= 12:
            ambiguous += 1
    counts = {f"rows {name}": n for name, n in formats.most_common()}
    counts["dd/mm values where day and month are both 12 or less"] = ambiguous
    return CheckResult(
        "L6", "event_time formats",
        "more than one format is a defect to normalise; an unparseable value is quarantined; "
        "assumed: plain and dd/mm times are UTC, dd/mm is day first, 13 digits are milliseconds",
        counts, DEFECT if len(formats) > 1 or unparseable else PROPERTY,
        [f"unparseable values: {dict(unparseable.most_common())}"],
    )


def lateness_by_row(rows: list[Row], wallclock_by_file: dict[str, dt.datetime]) -> list[tuple[Row, str, float]]:
    """(row, time format, lateness seconds) for every row with a parseable time and file time."""
    result = []
    for row in rows:
        name, event_time = parse_event_time(row.value("event_time") or "")
        file_time = wallclock_by_file.get(row.file_name)
        if event_time is not None and file_time is not None:
            result.append((row, name, (file_time - event_time).total_seconds()))
    return result


def check_lateness(rows: list[Row], wallclock_by_file: dict[str, dt.datetime]) -> CheckResult:
    """L7: lateness percentiles, rows past the reporting bucket, negative lateness."""
    measured = lateness_by_row(rows, wallclock_by_file)
    values = sorted(late for _, _, late in measured)
    if not values:
        return CheckResult("L7", "lateness", "needs parseable times", {"rows measured": 0}, UNRESOLVED)
    usual = sorted(v for v in values if not is_whole_hours(v))
    negative = Counter(name for _, name, late in measured if late < 0)
    counts = {"rows measured": len(values)}
    counts.update({f"p{p} seconds, all rows": int(nearest_rank(values, p)) for p in PERCENTILES})
    counts.update({f"p{p} seconds, without whole-hour rows": int(nearest_rank(usual, p)) for p in PERCENTILES})
    counts["max seconds"] = int(values[-1])
    counts[f"rows later than {LATE_REPORT_BUCKET_S} s"] = sum(v > LATE_REPORT_BUCKET_S for v in values)
    counts["rows with negative lateness"] = len([v for v in values if v < 0])
    counts["most negative, milliseconds"] = int(values[0] * 1000) if values[0] < 0 else 0
    return CheckResult(
        "L7", "lateness (file time minus event time)",
        "late events are a property the pipeline must handle; the threshold is sized from these "
        f"percentiles in an ADR; {LATE_REPORT_BUCKET_S} s is a reporting bucket only; negative "
        "lateness under one second is the file name dropping fractions of a second",
        counts, PROPERTY, [f"negative lateness by format: {dict(negative)}"],
    )


def check_whole_hour_lateness(rows: list[Row], wallclock_by_file: dict[str, dt.datetime]) -> CheckResult:
    """L18: rows late by a whole number of hours, grouped by hours and by format."""
    by_hours: dict[int, int] = defaultdict(int)
    by_format = Counter()
    for _, name, late in lateness_by_row(rows, wallclock_by_file):
        if is_whole_hours(late):
            by_hours[round(late / SECONDS_PER_HOUR)] += 1
            by_format[name] += 1
    return CheckResult(
        "L18", "late by whole hours",
        "rows late by whole hours could be genuinely late events or shifted clocks; a single "
        "repeated offset would point to a timezone shift; unresolved until tested further",
        {"rows": sum(by_hours.values()), "distinct hour offsets": len(by_hours)},
        UNRESOLVED if by_hours else PROPERTY,
        [f"rows by hours late: {dict(sorted(by_hours.items()))}", f"by format: {dict(by_format)}"],
    )
