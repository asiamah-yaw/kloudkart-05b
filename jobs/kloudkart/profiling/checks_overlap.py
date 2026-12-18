"""Cross-group overlap (L19): events of a later group whose event_id already
appeared in an earlier group, split by how they match: identical on every raw
column (a re-sent copy), identical on every column except event_time (a
re-run of the generator, shifted to a new clock), or different elsewhere."""
from __future__ import annotations

import statistics
from collections import Counter, defaultdict

from kloudkart.feed_contract import EXPECTED_COLUMNS
from kloudkart.profiling.checks_identity import normalised
from kloudkart.profiling.feed_reader import COLUMN_INDEX, Row
from kloudkart.profiling.normalise import parse_event_time
from kloudkart.report import CLEAN, PROPERTY, CheckResult

TIME_INDEX = COLUMN_INDEX["event_time"]
NORMALISED_TIME_POSITION = 0     # event_time is the first item of normalised()


def without_time(values: tuple) -> tuple:
    """A row's raw documented columns with event_time removed."""
    return values[:TIME_INDEX] + values[TIME_INDEX + 1:]


def check_overlap(label_a: str, rows_a: list[Row], label_b: str, rows_b: list[Row]) -> CheckResult:
    """L19: how rows of group B repeat events of the earlier group A."""
    width = len(EXPECTED_COLUMNS)
    in_a: dict[str, list[Row]] = defaultdict(list)
    for row in rows_a:
        in_a[row.value("event_id") or ""].append(row)
    conflict_ids_a = {eid for eid, group in in_a.items()
                      if len({tuple(r.fields) for r in group}) > 1}

    exact = shifted = other = norm_same = norm_shifted = 0
    shifts: list[float] = []
    files_b_with_repeat: set[str] = set()
    repeated_conflict_ids: set[str] = set()
    for row in rows_b:
        earlier = in_a.get(row.value("event_id") or "")
        if not earlier:
            continue
        files_b_with_repeat.add(row.file_name)
        if row.value("event_id") in conflict_ids_a:
            repeated_conflict_ids.add(row.value("event_id"))
        mine = tuple(row.fields[:width])
        raw = {tuple(r.fields[:width]) for r in earlier}
        if mine in raw:
            exact += 1
        elif without_time(mine) in {without_time(v) for v in raw}:
            shifted += 1
            match = next(r for r in earlier if without_time(tuple(r.fields[:width])) == without_time(mine))
            _, t_b = parse_event_time(row.value("event_time") or "")
            _, t_a = parse_event_time(match.value("event_time") or "")
            if t_a and t_b:
                shifts.append((t_b - t_a).total_seconds())
        else:
            other += 1
        norm = normalised(row)
        norm_a = {normalised(r) for r in earlier}
        if norm in norm_a:
            norm_same += 1
        elif norm[NORMALISED_TIME_POSITION + 1:] in {n[NORMALISED_TIME_POSITION + 1:] for n in norm_a}:
            norm_shifted += 1

    files_b = {r.file_name for r in rows_b}
    counts = {
        f"rows in {label_b}": len(rows_b),
        f"rows of {label_b} whose event_id is in {label_a}": exact + shifted + other,
        "identical on every raw column": exact,
        "identical except event_time": shifted,
        "different in another column": other,
        "after normalising: identical": norm_same,
        "after normalising: identical except event_time": norm_shifted,
        f"files of {label_b} holding a repeat": len(files_b_with_repeat),
        f"files of {label_b} holding no repeat": len(files_b - files_b_with_repeat),
        f"event_ids in conflict within {label_a} that repeat in {label_b}": len(repeated_conflict_ids),
    }
    notes = []
    if shifts:
        by_value = Counter(round(s, 3) for s in shifts)
        notes.append(f"event_time shift seconds: min {min(shifts):g}, median {statistics.median(shifts):g}, "
                     f"max {max(shifts):g}, distinct values {len(by_value)}")
        notes.append(f"shift seconds by rows (formats without seconds or with milliseconds round "
                     f"differently): {dict(by_value.most_common(8))}")
    return CheckResult(
        "L19", f"{label_b} repeating {label_a}",
        "a repeat identical on every column is a re-sent copy; a repeat identical except event_time "
        "is a re-run of the generator on a new clock (a test-setup effect, not a feed defect); "
        "anything else differs in content and is reported apart",
        counts, PROPERTY if exact + shifted + other else CLEAN, notes,
    )
