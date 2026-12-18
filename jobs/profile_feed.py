"""Profile the landed feed files: every lead counted exactly, with its rule and verdict.

Runs inside the Spark container with plain Python (no Spark: the raw bytes are
what is being judged). Prints the report; tools/save_report.py saves it:
    python tools/save_report.py --name feed_profile --run 6 profile_feed.py \
        --cohort dev=2-61 --cohort normal_rerun=63-122 --cohort normal_new=123-461 \
        --cohort replay=462-690

--cohort label=first-last (repeatable, in landing order) names a range of
sequence numbers. The checks run once per cohort, then each later cohort is
compared with each earlier one (L19), then the checks run once over all files.
Counts in the all-files section include repeats across cohorts, so rates are
quoted from one cohort, never from that section. Ends with a manifest of every
file (cohort, bytes, SHA-256, header, data records) so the counts can be
re-derived from the committed snapshot of the feed.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from kloudkart.profiling.checks_files import check_feed_rate, check_file_format, check_headers, check_sequence
from kloudkart.profiling.checks_disposition import check_first_problem
from kloudkart.profiling.checks_identity import check_event_ids
from kloudkart.profiling.checks_overlap import check_overlap
from kloudkart.profiling.checks_price import check_prices
from kloudkart.profiling.checks_semantics import check_checkout, check_relabelled
from kloudkart.profiling.checks_time import check_lateness, check_time_formats, check_whole_hour_lateness
from kloudkart.profiling.checks_values import (
    check_blank_customers, check_blank_sessions, check_carriage_returns, check_categories,
    check_column_count, check_event_types, check_markets, check_product_ids, check_quantity,
)
from kloudkart.profiling.feed_reader import FeedFile, Row, read_landing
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


def rows_of(files: list[FeedFile]) -> list[Row]:
    """All data rows of the given files, in file order."""
    return [row for f in files for row in f.rows]


def same_run_before(files: list[FeedFile], chosen: list[FeedFile]) -> list[FeedFile]:
    """Files of the same generator run that landed before `chosen`.

    A fresh generator run skips one sequence number before its first file (L1, and
    the generator logs); a re-upload continues without a gap. So the run reaches
    back from the chosen files' first number to the nearest missing number. Files
    of an earlier run are left out: a re-run repeats their event_ids with new times.
    """
    present = {f.seq for f in files if f.seq is not None}
    first = min((f.seq for f in chosen if f.seq is not None), default=0)
    start = first
    while start - 1 in present:
        start -= 1
    return [f for f in files if f.seq is not None and start <= f.seq < first]


def section(title: str, results: list[CheckResult]) -> list[str]:
    """A titled block of check results followed by its summary."""
    lines = ["", "=" * 72, title, "=" * 72]
    for result in results:
        lines += [""] + render_check(result)
    return lines + [""] + render_summary(results)


def run_checks(files: list[FeedFile], whole_feed: bool, prior: list[FeedFile]) -> list[CheckResult]:
    """Every check, in lead order, over one set of files.

    whole_feed: True when files is the whole landing folder.
    prior: files that landed before this set (for event_ids reused from earlier events).
    """
    rows = rows_of(files)
    wallclock_by_file = {f.name: f.wallclock for f in files if f.wallclock is not None}
    return [
        check_sequence(files, whole_feed), check_headers(files), check_column_count(rows),
        check_event_types(rows), check_categories(rows), check_time_formats(rows),
        check_lateness(rows, wallclock_by_file), check_event_ids(rows), check_prices(rows),
        check_quantity(rows), check_product_ids(rows), check_blank_customers(rows),
        check_file_format(files), check_feed_rate(files), check_markets(rows),
        check_blank_sessions(rows), check_carriage_returns(rows),
        check_whole_hour_lateness(rows, wallclock_by_file), check_checkout(files),
        check_relabelled(files, prior), check_first_problem(files, prior),
    ]


def main() -> int:
    ap = argparse.ArgumentParser(description="Profile the landed feed files.")
    ap.add_argument("--landing", type=Path, default=Path(DEFAULT_LANDING), help="folder of feed files")
    ap.add_argument("--cohort", type=parse_cohort, action="append", default=[],
                    help="label=first-last sequence range; repeatable")
    ap.add_argument("--note", default="", help="one line printed in the header, for example why the rules changed")
    args = ap.parse_args()
    if not args.landing.is_dir():
        print(f"STOPPED: landing folder not found: {args.landing}", file=sys.stderr)
        return 1
    files = read_landing(args.landing)
    if not files:
        print(f"STOPPED: no files in {args.landing}", file=sys.stderr)
        return 1

    lines = environment_lines() + [SYNTHETIC_NOTE, f"# landing: {args.landing}"]
    if args.note:
        lines.append(f"# note: {args.note}")
    lines.append(f"# files read: {len(files)}; data records: {sum(len(f.rows) for f in files)}")
    scopes = []
    cohort_of: dict[str, str] = {}
    for label, first, last in args.cohort:
        chosen = [f for f in files if f.seq is not None and first <= f.seq <= last]
        cohort_of.update({f.name: label for f in chosen})
        lines.append(f"# cohort {label}: sequence {first}-{last}, {len(chosen)} files, "
                     f"{sum(len(f.rows) for f in chosen)} data records")
        scopes.append((f"COHORT {label}", chosen))
    lines.append(f"# files in no cohort: {sum(f.name not in cohort_of for f in files)}")

    for title, chosen in scopes:
        lines += section(title, run_checks(chosen, whole_feed=False, prior=same_run_before(files, chosen)))

    if len(scopes) > 1:
        lines += ["", "=" * 72, "ACROSS COHORTS (each later cohort against each earlier one)", "=" * 72]
        for i, (title_a, files_a) in enumerate(scopes):
            for title_b, files_b in scopes[i + 1:]:
                result = check_overlap(title_a.removeprefix("COHORT "), rows_of(files_a),
                                       title_b.removeprefix("COHORT "), rows_of(files_b))
                lines += [""] + render_check(result)

    lines += section("ALL FILES (includes repeats across cohorts; do not quote rates from here)",
                     run_checks(files, whole_feed=True, prior=[]))

    lines += ["", "MANIFEST (name, cohort, bytes, sha256, header, data records)"]
    lines += [f"  {f.name} {cohort_of.get(f.name, '-')} {f.size_bytes} {f.sha256} "
              f"{'yes' if f.header else 'no'} {len(f.rows)}" for f in files]
    lines.append(f"  total data records: {sum(len(f.rows) for f in files)}")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
