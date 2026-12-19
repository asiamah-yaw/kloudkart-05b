"""Prove a scoreboard table equals the same counts computed straight from raw_events.

Used after a scoreboard change (runbook.md, section 6). Every scoreboard table <table>
shipped by a change comes with a view <table>_expected that computes the same columns
from raw_events. This compares the two row by row, both ways, and prints PASS or FAIL.

Runs in the Spark container with plain Python, through the report saver:
    python tools/save_report.py --name check_board_main --run 1 check_board.py --run main --table scoreboard_5min

A difference of 0 rows means every window and category holds exactly what raw_events
holds: nothing counted twice, nothing skipped. Exits non-zero on FAIL.
"""
from __future__ import annotations

import argparse
import re
import sys

from kloudkart.db import connect, schema_for
from kloudkart.report import environment_lines

TABLE_NAME = re.compile(r"^[a-z][a-z0-9_]{0,50}$")  # the name goes into SQL text, so it is checked first


def main() -> int:
    ap = argparse.ArgumentParser(description="Compare a scoreboard table with its _expected view.")
    ap.add_argument("--run", required=True, help="run name")
    ap.add_argument("--table", required=True, help="scoreboard table, for example scoreboard_5min")
    args = ap.parse_args()
    if not TABLE_NAME.match(args.table):
        print(f"STOPPED: table name not accepted: {args.table}")
        return 2
    table, expected = args.table, f"{args.table}_expected"
    schema = schema_for(args.run)
    with connect(schema) as conn:
        q = lambda sql: conn.execute(sql).fetchall()  # noqa: E731
        found = {name for (name,) in q(
            "select table_name from information_schema.tables "
            f"where table_schema = '{schema}' and table_name in ('{table}', '{expected}')")}
        if found != {table, expected}:
            print(f"STOPPED: schema {schema} needs both {table} and {expected}; found {sorted(found)}")
            return 2
        columns = [name for (name,) in q(
            "select column_name from information_schema.columns "
            f"where table_schema = '{schema}' and table_name = '{expected}' order by ordinal_position")]
        cols = ", ".join(columns)
        only_table = q(f"select count(*) from (select {cols} from {table} except all select {cols} from {expected}) d")[0][0]
        only_expected = q(f"select count(*) from (select {cols} from {expected} except all select {cols} from {table}) d")[0][0]
        rows_table = q(f"select count(*) from {table}")[0][0]
        rows_expected = q(f"select count(*) from {expected}")[0][0]
        sums = [c for c in ("views", "cart_adds", "purchases", "purchase_value") if c in columns]
        totals = ", ".join(f"sum({c})" for c in sums)
        got = q(f"select {totals} from {table}")[0] if sums else ()
        want = q(f"select {totals} from {expected}")[0] if sums else ()

    for line in environment_lines():
        print(line)
    print(f"# run: {args.run}; schema: {schema}; table: {table}; compared with: {expected}")
    print(f"# columns compared: {cols}")
    print()
    ok = only_table == 0 and only_expected == 0
    print(f"{'PASS' if ok else 'FAIL'}  {table} = {expected}, row by row  "
          f"({rows_table} rows in the table, {rows_expected} expected; "
          f"{only_table} only in the table, {only_expected} only expected)")
    if sums:
        print()
        print("TOTALS")
        for name, a, b in zip(sums, got, want):
            print(f"  {name}: table {a}, expected {b}")
    print()
    print("ALL PASSED" if ok else "1 FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
