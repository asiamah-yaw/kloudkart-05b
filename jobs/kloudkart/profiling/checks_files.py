"""File-level checks: sequence gaps (L1), missing headers (L2), file format
(L13) and the feed's delivered rate (L14). Each returns a CheckResult."""
from __future__ import annotations

import statistics

from kloudkart.feed_contract import DOCUMENTED_MAX_ROWS, DOCUMENTED_MIN_ROWS, EXPECTED_COLUMNS
from kloudkart.profiling.feed_reader import FeedFile
from kloudkart.report import CLEAN, DEFECT, PROPERTY, UNRESOLVED, CheckResult

LIST_LIMIT = 20  # print a list of numbers only when it is this short


def short_list(numbers: list[int]) -> str:
    """The numbers themselves when few, otherwise only how many."""
    return str(numbers) if len(numbers) <= LIST_LIMIT else f"{len(numbers)} numbers (list omitted)"


def check_sequence(files: list[FeedFile], whole_feed: bool) -> CheckResult:
    """L1: sequence numbers missing between files, and before the first file.

    whole_feed: True when files is the whole landing folder. Numbers before the
    first file are only judged then; a cohort that starts later is not missing them.
    """
    seqs = [f.seq for f in files if f.seq is not None]
    present = set(seqs)
    first, last = (min(seqs), max(seqs)) if seqs else (0, 0)
    before_first = list(range(1, first)) if whole_feed else []
    inside = [s for s in range(first, last + 1) if s not in present]
    repeated = len(seqs) - len(present)
    if inside or repeated:
        verdict = DEFECT
    elif before_first:
        verdict = UNRESOLVED
    else:
        verdict = CLEAN
    return CheckResult(
        "L1", "sequence numbers",
        "a number missing between files, or used twice, is a defect; numbers missing "
        "before the first file (judged over the whole folder only) are unresolved until "
        "the generator log is checked",
        {"files with a sequence number": len(seqs), "first": first, "last": last,
         "missing before first": len(before_first), "missing between first and last": len(inside),
         "numbers used more than once": repeated},
        verdict,
        [f"missing before first: {short_list(before_first)}", f"missing between: {short_list(inside)}"],
    )


def check_headers(files: list[FeedFile]) -> CheckResult:
    """L2: files whose first record is not the contract header, found by content."""
    readable = [f for f in files if f.decode_error is None]
    missing = [f for f in readable if f.header is None]
    wider = [f for f in readable if f.header is not None and len(f.header) > len(EXPECTED_COLUMNS)]
    notes = [f"no header: {f.name} ({len(f.rows)} data records)" for f in missing]
    notes += [f"wider header: {f.name} columns {f.header}" for f in wider]
    return CheckResult(
        "L2", "header line",
        "a file whose first record is not the documented header is a defect: a reader "
        "expecting a header would take its first event as column names and lose it",
        {"readable files": len(readable), "with header": len(readable) - len(missing),
         "without header": len(missing), "header with extra columns": len(wider),
         "data records in files without header": sum(len(f.rows) for f in missing)},
        DEFECT if missing else CLEAN,
        notes,
    )


def check_file_format(files: list[FeedFile]) -> CheckResult:
    """L13: encoding, byte-order mark, empty files, header-only files, names, line endings, size."""
    rows_per_file = [len(f.rows) for f in files if f.decode_error is None]
    counts = {
        "files": len(files),
        "not valid UTF-8": sum(f.decode_error is not None for f in files),
        "with byte-order mark": sum(f.has_bom for f in files),
        "zero bytes": sum(f.size_bytes == 0 for f in files),
        "header only, no data": sum(f.header is not None and not f.rows for f in files),
        "name not matching the pattern": sum(f.seq is None for f in files),
        "with CRLF line endings": sum(f.has_crlf for f in files),
        "data records per file, min": min(rows_per_file, default=0),
        "data records per file, median": int(statistics.median(rows_per_file)) if rows_per_file else 0,
        "data records per file, max": max(rows_per_file, default=0),
        f"files outside the documented {DOCUMENTED_MIN_ROWS}-{DOCUMENTED_MAX_ROWS} rows":
            sum(not DOCUMENTED_MIN_ROWS <= n <= DOCUMENTED_MAX_ROWS for n in rows_per_file),
    }
    broken = sum(counts[k] for k in ("not valid UTF-8", "with byte-order mark", "zero bytes",
                                     "header only, no data", "name not matching the pattern"))
    notes = [f"{f.name}: {f.decode_error}" for f in files if f.decode_error]
    return CheckResult(
        "L13", "file format",
        "invalid UTF-8, a byte-order mark, empty or header-only files and bad names are "
        "defects; CRLF line endings are a property the reader must handle",
        counts, DEFECT if broken else PROPERTY, notes,
    )


def check_feed_rate(files: list[FeedFile]) -> CheckResult:
    """L14: events per second delivered, from data records and file-name times."""
    timed = sorted((f for f in files if f.wallclock is not None), key=lambda f: f.wallclock)
    records = sum(len(f.rows) for f in timed)
    span_s = int((timed[-1].wallclock - timed[0].wallclock).total_seconds()) if len(timed) > 1 else 0
    notes = ["rate = data records / seconds between the first and last file-name times"]
    if span_s:
        notes.append(f"rate = {records} / {span_s} = {records / span_s:.2f} events per second")
        notes.append(f"files per minute = {len(timed)} / {span_s} * 60 = {len(timed) / span_s * 60:.2f}")
    return CheckResult(
        "L14", "delivered feed rate",
        "a property, measured for the load test's baseline",
        {"files": len(timed), "data records": records, "span seconds": span_s},
        PROPERTY, notes,
    )
