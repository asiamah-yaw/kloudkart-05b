"""Evidence for the cart watch (sql/005_cart_watch.sql): a planted test, then a real run.

Run on the host, with the stack up, after the run's job has been started once
(starting applies sql/004 and sql/005 to the run's schema):
    python tools/cart_watch_evidence.py --run main --run-number 1

Part 1, the planted test: in a throwaway schema (kk_cart_watch_test, dropped at the end) it
builds a 5-minute scoreboard by hand: one category converting steadily at 21% for an hour,
then a window where conversion falls to 5.5%, then a window too small to judge. It checks
that the view labels each window exactly as the rule says. The feed itself never stops
converting, so a planted case is the only way to see the flag fire.
Part 2, the real run: how the view labels every window of the run, and the cart adds per
window, so the minimums in the rule can be checked against real traffic.
Writes reports/cart_watch_<run>_run<N>.txt and refuses to overwrite one.
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys

from stack import REPO, psql_rows, psql_script

TEST_SCHEMA = "kk_cart_watch_test"
TEST_CATEGORY = "Phones and Accessories"
BOARD_DDL = """
create table scoreboard_5min (
    window_start timestamptz not null, category text not null, views bigint not null default 0,
    cart_adds bigint not null default 0, purchases bigint not null default 0,
    purchase_value numeric(14, 2) not null default 0, late_events bigint not null default 0,
    updated_at timestamptz not null default now(), primary key (window_start, category));
"""
PLANTED = f"""
insert into scoreboard_5min (window_start, category, cart_adds, purchases)
select timestamptz '2026-12-19 10:00+00' + make_interval(mins => 5 * i), '{TEST_CATEGORY}', 200, 42
from generate_series(0, 11) as i;
insert into scoreboard_5min (window_start, category, cart_adds, purchases) values
    ('2026-12-19 11:00+00', '{TEST_CATEGORY}', 220, 12),
    ('2026-12-19 11:05+00', '{TEST_CATEGORY}', 60, 2);
"""
# window start (UTC, HH:MM) -> the label the rule must give it
EXPECTED = {"10:00": "no baseline yet", "10:05": "no baseline yet"}
EXPECTED.update({f"10:{m:02d}": "normal" for m in range(10, 60, 5)})
EXPECTED.update({"11:00": "CARTS NOT CHECKING OUT", "11:05": "too few cart adds to judge"})
VIEW_COLUMNS = "to_char(window_start at time zone 'UTC', 'HH24:MI'), category, cart_adds, purchases, " \
               "conversion_pct, previous_hour_pct, status"


def planted_test() -> tuple[bool, list[str]]:
    """Build the planted scoreboard, read the view, compare with EXPECTED, drop the schema."""
    view_sql = (REPO / "sql" / "005_cart_watch.sql").read_text(encoding="utf-8")
    psql_script(TEST_SCHEMA, f"drop schema if exists {TEST_SCHEMA} cascade;")
    try:
        psql_script(TEST_SCHEMA, BOARD_DDL + view_sql + PLANTED)
        rows = psql_rows(TEST_SCHEMA, f"select {VIEW_COLUMNS} from cart_watch order by window_start")
    finally:
        psql_script(TEST_SCHEMA, f"drop schema if exists {TEST_SCHEMA} cascade;")
    got = {r[0]: r[6] for r in rows}
    lines = [f"  {r[0]}  carts {r[2]:>4}  purchases {r[3]:>3}  conversion {r[4]:>5}%  "
             f"previous hour {r[5] or '-':>5}%  {r[6]}" for r in rows]
    return got == EXPECTED, lines


def main() -> int:
    ap = argparse.ArgumentParser(description="Evidence for the cart watch view.")
    ap.add_argument("--run", required=True, help="run name, for example main")
    ap.add_argument("--run-number", type=int, required=True)
    args = ap.parse_args()
    report = REPO / "reports" / f"cart_watch_{args.run}_run{args.run_number}.txt"
    if report.exists():
        print(f"STOPPED: reports/{report.name} already exists; use the next --run-number")
        return 2
    schema = f"kk_{args.run}"
    if not psql_rows(schema, "select 1 from information_schema.views "
                             f"where table_schema = '{schema}' and table_name = 'cart_watch'"):
        print(f"STOPPED: no cart_watch view in {schema}; start the run's job once so sql/005 is applied")
        return 2

    ok, planted = planted_test()
    by_status = psql_rows(schema, "select status, count(*) from cart_watch group by 1 order by 2 desc")
    flagged = psql_rows(schema, f"select {VIEW_COLUMNS} from cart_watch "
                                "where status = 'CARTS NOT CHECKING OUT' order by window_start, category")
    carts = psql_rows(schema, "select count(*), min(cart_adds), "
                              "percentile_cont(0.5) within group (order by cart_adds), max(cart_adds) "
                              "from scoreboard_5min where cart_adds > 0")[0]
    span = psql_rows(schema, "select min(window_start), max(window_start) from scoreboard_5min")[0]

    out = [f"# report: cart_watch_{args.run}_run{args.run_number}",
           f"# written (UTC): {dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')}",
           f"# command: python tools/cart_watch_evidence.py --run {args.run} --run-number {args.run_number}",
           "# source: sql/005_cart_watch.sql; no timings in this report", "",
           f"{'PASS' if ok else 'FAIL'}  planted test: every window labelled as the rule says "
           f"({len(EXPECTED)} windows, schema {TEST_SCHEMA}, dropped afterwards)", *planted, "",
           f"real run {args.run}: windows from {span[0]} to {span[1]}",
           f"windows with cart adds: {carts[0]}; cart adds per window: min {carts[1]}, "
           f"median {carts[2]}, max {carts[3]}",
           "labels: " + ", ".join(f"{s} {n}" for s, n in by_status),
           f"windows flagged CARTS NOT CHECKING OUT: {len(flagged)}",
           *[f"  {r[0]}  {r[1]}  carts {r[2]}  purchases {r[3]}  conversion {r[4]}%  "
             f"previous hour {r[5]}%" for r in flagged], "",
           "ALL PASSED" if ok else "1 FAILED"]
    report.write_text("\n".join(out) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote reports/{report.name}")
    print("DONE" if ok else "1 FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
