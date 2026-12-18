"""Event identity (L8): rows sharing an event_id, split into duplicates (same
content) and conflicts (different content), within and across files, judged
on raw values and on normalised values; plus two candidate keys tested."""
from __future__ import annotations

from collections import defaultdict

from kloudkart.feed_contract import EXPECTED_COLUMNS
from kloudkart.profiling.feed_reader import Row
from kloudkart.profiling.normalise import category_key, city_key, event_kind, parse_event_time, spelling_key
from kloudkart.report import CLEAN, DEFECT, CheckResult


def normalised(row: Row) -> tuple:
    """Row content with spellings and time formats made comparable (profiling only)."""
    _, event_time = parse_event_time(row.value("event_time") or "")
    return (
        event_time.isoformat() if event_time else row.value("event_time"),
        row.value("session_id"), row.value("customer_id"), row.value("product_id"),
        category_key(row.value("category") or ""), event_kind(row.value("event_type") or ""),
        row.value("quantity"), row.value("unit_price"), spelling_key(row.value("currency") or ""),
        row.value("device"), city_key(row.value("city") or ""),
    )


def check_event_ids(rows: list[Row]) -> CheckResult:
    """L8: duplicates against conflicts per event_id, and how many events each key yields."""
    by_id: dict[str, list[Row]] = defaultdict(list)
    for row in rows:
        by_id[row.value("event_id") or ""].append(row)
    shared = {eid: group for eid, group in by_id.items() if len(group) > 1}
    counts = {
        "rows": len(rows),
        "distinct event_id": len(by_id),
        "event_ids on more than one row": len(shared),
        "extra rows beyond the first per event_id": sum(len(g) - 1 for g in shared.values()),
        "blank event_id rows": len(by_id.get("", [])),
    }
    raw_duplicate_copies = raw_conflict_ids = norm_conflict_ids = same_file = across_files = 0
    for group in shared.values():
        raw_versions = {tuple(r.fields) for r in group}
        norm_versions = {normalised(r) for r in group}
        raw_duplicate_copies += len(group) - len(raw_versions)
        raw_conflict_ids += len(raw_versions) > 1
        norm_conflict_ids += len(norm_versions) > 1
        files = {r.file_name for r in group}
        same_file += len(files) < len(group)
        across_files += len(files) > 1
    counts["copies identical on raw values"] = raw_duplicate_copies
    counts["event_ids with different raw content"] = raw_conflict_ids
    counts["event_ids with different content after normalising"] = norm_conflict_ids
    counts["event_ids repeated within one file"] = same_file
    counts["event_ids repeated across files"] = across_files

    four_column = defaultdict(set)
    for row in rows:
        _, event_time = parse_event_time(row.value("event_time") or "")
        key = (row.value("event_id"), row.value("customer_id"), row.value("product_id"), event_time)
        four_column[key].add(normalised(row))
    counts["events by event_id + customer + product + time"] = len(four_column)
    counts["of those keys holding different content"] = sum(len(v) > 1 for v in four_column.values())
    counts["events by event_id + normalised content"] = len({(r.value("event_id"), normalised(r)) for r in rows})

    examples = [f"{eid}: " + " | ".join(f"{r.file_name}#{r.record_number}" for r in group)
                for eid, group in list(shared.items())[:5]]
    return CheckResult(
        "L8", "event_id duplicates and conflicts",
        "the same event_id with the same content is a duplicate to drop; the same event_id with "
        "different content is a conflict, so event_id alone is not a safe key; candidate keys are "
        f"tested here and chosen in an ADR (compared over the {len(EXPECTED_COLUMNS)} documented columns)",
        counts, DEFECT if shared else CLEAN, ["examples:"] + examples,
    )
