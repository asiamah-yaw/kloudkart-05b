"""Profile the landed feed files: every lead counted exactly, with its rule and verdict.

Runs inside the Spark container with plain Python (no Spark: the raw bytes are
what is being judged). Prints the report; tools/save_report.py saves it:
    python tools/save_report.py --name feed_profile --run 1 profile_feed.py --cohort dev=2-61

--cohort label=first-last (repeatable) names a range of sequence numbers; the
checks run once per cohort and once over all files. Ends with a manifest of
every file (bytes, SHA-256, header, data records) so the counts can be
re-derived from the committed snapshot of the feed.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from kloudkart.profiling.checks_files import check_feed_rate, check_file_format, check_headers, check_sequence
from kloudkart.profiling.checks_identity import check_event_ids
from kloudkart.profiling.checks_price import check_prices
from kloudkart.profiling.checks_time import check_lateness, check_time_formats, check_whole_hour_lateness
from kloudkart.profiling.checks_values import (
    check_blank_customers, check_blank_sessions, check_carriage_returns, check_categories,
    check_column_count, check_event_types, check_markets, check_product_ids, check_quantity,
)
from kloudkart.profiling.feed_reader import FeedFile, read_landing
from kloudkart.report import CheckResult, environment_lines, render_check, render_summary

DEFAULT_LANDING = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
SYNTHETIC_NOTE = ("# data: synthetic feed from the course's event_generator.py; ids are generated, "
                  "so no real person's data is profiled or committed")


def parse_cohort(text: str) -> tuple[str, int, int]:
    """'dev=2-61' -> ('dev', 2, 61)."""
    try:
        label, bounds = text.split("=")
        first, last = (int(n) for n in bounds.split("-"))
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected label=first-last, got {text!r}") from None
    if first > last:
        raise argparse.ArgumentTypeError(f"first is after last in {text!r}")
    return label, first, last


def run_checks(files: list[FeedFile]) -> list[CheckResult]:
    """Every check, in lead order, over one set of files."""
    rows = [row for f in files for row in f.rows]
    wallclock_by_file = {f.name: f.wallclock for f in files if f.wallclock is not None}
    return [
        check_sequence(files), check_headers(files), check_column_count(rows),
        check_event_types(rows), check_categories(rows), check_time_formats(rows),
        check_lateness(rows, wallclock_by_file), check_event_ids(rows), check_prices(rows),
        check_quantity(rows), check_product_ids(rows), check_blank_customers(rows),
        check_file_format(files), check_feed_rate(files), check_markets(rows),
        check_blank_sessions(rows), check_carriage_returns(rows),
        check_whole_hour_lateness(rows, wallclock_by_file),
    ]


def main() -> int:
    ap = argparse.ArgumentParser(description="Profile the landed feed files.")
    ap.add_argument("--landing", type=Path, default=Path(DEFAULT_LANDING), help="folder of feed files")
    ap.add_argument("--cohort", type=parse_cohort, action="append", default=[],
                    help="label=first-last sequence range; repeatable")
    args = ap.parse_args()
    if not args.landing.is_dir():
        print(f"STOPPED: landing folder not found: {args.landing}", file=sys.stderr)
        return 1
    files = read_landing(args.landing)
    if not files:
        print(f"STOPPED: no files in {args.landing}", file=sys.stderr)
        return 1

    lines = environment_lines() + [SYNTHETIC_NOTE, f"# landing: {args.landing}"]
    lines.append(f"# files read: {len(files)}; data records: {sum(len(f.rows) for f in files)}")
    scopes = []
    for label, first, last in args.cohort:
        chosen = [f for f in files if f.seq is not None and first <= f.seq <= last]
        lines.append(f"# cohort {label}: sequence {first}-{last}, {len(chosen)} files, "
                     f"{sum(len(f.rows) for f in chosen)} data records")
        scopes.append((f"COHORT {label}", chosen))
    scopes.append(("ALL FILES", files))

    for title, chosen in scopes:
        results = run_checks(chosen)
        lines += ["", "=" * 72, title, "=" * 72]
        for result in results:
            lines += [""] + render_check(result)
        lines += [""] + render_summary(results)

    lines += ["", "MANIFEST (name, bytes, sha256, header, data records)"]
    lines += [f"  {f.name} {f.size_bytes} {f.sha256} {'yes' if f.header else 'no'} {len(f.rows)}"
              for f in files]
    lines.append(f"  total data records: {sum(len(f.rows) for f in files)}")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
