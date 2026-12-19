"""Compare two runs' tables row by row: did both engines store exactly the same data?

Runs in the Spark container with plain Python, through the report saver:
    python tools/save_report.py --name compare_drill_plaindrill --run 1 compare_runs.py --run drill --other plaindrill

Both runs must have read the same feed files (tools/copy_feed.py copies a run's
folder with its file times). Checks, each PASS or FAIL (exit non-zero if any fails):
1. raw_events: the same rows, every column that describes the event (the columns
   that say which run, batch or moment stored it are left out);
2. quarantine: the same rows set aside, for the same reasons;
3. scoreboard: the same counts and value, per minute and category.
"""
from __future__ import annotations

import argparse
import sys

from kloudkart.db import connect, schema_for
from kloudkart.report import environment_lines

RUN_COLUMNS = {"stream_id", "batch_id", "inserted_at", "updated_at"}
TABLES = {   # table -> columns compared, in the run-independent order
    "raw_events": ("event_key", "event_id", "event_time", "session_id", "customer_id", "product_id",
                   "category", "category_corrected", "kind", "quantity", "quantity_invalid",
                   "unit_price_ghs", "price_converted", "price_unusable", "device", "city",
                   "extra_columns", "content_hash", "is_late", "file_name", "file_landed_at"),
    "quarantine": ("line_hash", "reason", "raw_line", "event_id", "file_name", "file_landed_at"),
    "scoreboard": ("minute", "category", "views", "cart_adds", "purchases", "purchase_value", "late_events"),
}


def differences(conn, table: str, columns: tuple[str, ...], first: str, second: str) -> tuple[int, int, int]:
    """Rows in the first run only, in the second only, and rows in each table."""
    cols = ", ".join(columns)
    only = lambda a, b: conn.execute(  # noqa: E731
        f"select count(*) from (select {cols} from {a}.{table} except all select {cols} from {b}.{table}) x"
    ).fetchone()[0]
    sizes = [conn.execute(f"select count(*) from {s}.{table}").fetchone()[0] for s in (first, second)]
    return only(first, second), only(second, first), sizes


def main() -> int:
    ap = argparse.ArgumentParser(description="Compare two runs' tables row by row.")
    ap.add_argument("--run", required=True, help="first run, for example drill")
    ap.add_argument("--other", required=True, help="second run, for example plaindrill")
    args = ap.parse_args()
    first, second = schema_for(args.run), schema_for(args.other)
    print("\n".join(environment_lines()))
    print(f"# runs compared: {args.run} ({first}) and {args.other} ({second})")
    print(f"# columns left out (which run, batch or moment stored a row): {', '.join(sorted(RUN_COLUMNS))}")
    print()
    failed = False
    with connect(first) as conn:
        for table, columns in TABLES.items():
            a_only, b_only, sizes = differences(conn, table, columns, first, second)
            ok = a_only == 0 and b_only == 0
            failed |= not ok
            print(f"{'PASS' if ok else 'FAIL'}  {table}: same rows  ({sizes[0]} and {sizes[1]} rows; "
                  f"{a_only} only in {args.run}, {b_only} only in {args.other})")
    print()
    print("ALL PASSED" if not failed else "SOME CHECKS FAILED")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
