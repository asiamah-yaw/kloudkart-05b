"""Daily purchases (sql/006_daily_purchases.sql): list them, or prove them against a reconciliation.

Run on the host, with the stack up, after the run's job has been started once (starting
applies sql/006 to the run's schema):
    python tools/daily_purchases.py --run sale
        lists every day: purchases and their value in GHS, to put next to Finance's figures
    python tools/daily_purchases.py --run main --against reports/reconcile_main_run5.txt --run-number 1
        also checks that the days add up to the reconciliation's purchase count and value,
        and writes reports/daily_purchases_<run>_run<N>.txt (refuses to overwrite one)

The reconciliation's figures are read from its report, not typed in. No timings here.
Standard library only.
"""
from __future__ import annotations

import argparse
import datetime as dt
import re
import sys
from decimal import Decimal
from pathlib import Path

from stack import REPO, psql_rows

VIEW_ROWS_SQL = "select day, purchases, purchase_value_ghs from daily_purchases order by day"
KINDS_LINE = re.compile(r"events stored by kind: .*'purchase': (\d+)")
VALUE_LINE = re.compile(r"purchase value, GHS: ([\d.]+)")


def reconciled_totals(report: Path) -> tuple[int, Decimal]:
    """Purchase count and value from a reconciliation report's TOTALS block."""
    text = report.read_text(encoding="utf-8")
    kinds, value = KINDS_LINE.search(text), VALUE_LINE.search(text)
    if not kinds or not value:
        raise ValueError(f"{report.name} has no purchase count or purchase value line")
    return int(kinds.group(1)), Decimal(value.group(1))


def main() -> int:
    ap = argparse.ArgumentParser(description="List daily purchases, or prove them against a reconciliation.")
    ap.add_argument("--run", required=True, help="run name, for example main")
    ap.add_argument("--against", type=Path, help="a reconciliation report of the same run")
    ap.add_argument("--run-number", type=int, help="with --against: number of the report to write")
    args = ap.parse_args()
    if (args.against is None) != (args.run_number is None):
        print("STOPPED: give --against and --run-number together, or neither")
        return 2
    schema = f"kk_{args.run}"
    if not psql_rows(schema, "select 1 from information_schema.views "
                             f"where table_schema = '{schema}' and table_name = 'daily_purchases'"):
        print(f"STOPPED: no daily_purchases view in {schema}; start the run's job once so sql/006 is applied")
        return 2
    days = psql_rows(schema, VIEW_ROWS_SQL)
    table = ["  day          purchases   value (GHS)"]
    table += [f"  {day}  {int(n):>9}  {Decimal(value):>12,.2f}" for day, n, value in days]
    count = sum(int(n) for _, n, _ in days)
    value = sum((Decimal(v) for _, _, v in days), Decimal("0"))
    table.append(f"  all days    {count:>9}  {value:>12,.2f}")
    if args.against is None:
        print("\n".join(table))
        print("DONE")
        return 0

    report = REPO / "reports" / f"daily_purchases_{args.run}_run{args.run_number}.txt"
    if report.exists():
        print(f"STOPPED: reports/{report.name} already exists; use the next --run-number")
        return 2
    against = args.against if args.against.is_absolute() else REPO / args.against
    expected_count, expected_value = reconciled_totals(against)
    checks = [
        ("purchases: all days = reconciliation", count == expected_count, f"{count} = {expected_count}"),
        ("purchase value, GHS: all days = reconciliation", value == expected_value, f"{value} = {expected_value}"),
    ]
    failed = sum(not ok for _, ok, _ in checks)
    out = [f"# report: {report.stem}",
           f"# written (UTC): {dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')}",
           f"# command: python tools/daily_purchases.py --run {args.run} --against {args.against.as_posix()} "
           f"--run-number {args.run_number}",
           f"# source: view daily_purchases (sql/006_daily_purchases.sql) in schema {schema}; "
           f"compared with {against.relative_to(REPO).as_posix()}; no timings in this report", "",
           "daily_purchases:", *table, "",
           *[f"{'PASS' if ok else 'FAIL'}  {name}  ({detail})" for name, ok, detail in checks], "",
           "ALL PASSED" if not failed else f"{failed} FAILED"]
    report.write_text("\n".join(out) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote reports/{report.name}")
    print("DONE" if not failed else f"{failed} FAILED")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
