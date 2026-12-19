"""Reconcile a run's feed files against its tables: nothing lost, nothing counted twice.

Runs in the Spark container with plain Python, through the report saver:
    python tools/save_report.py --name reconcile_main --run 1 reconcile.py --run main

Checks, each PASS or FAIL (the job exits non-zero if any fails):
1. Every feed file in landing/<run>/ was processed, and the data lines the database
   recorded for it equal the data lines counted in the file itself.
2. Data lines in = inserted + duplicates + set aside + set aside again, over all batches.
3. The scoreboard equals the raw events, per minute and category and in total.
4. No event is stored twice: one row per event_key and per (event_id, content).
Then prints the totals Nana would read: events by kind, purchase value, rows set aside by reason.
"""
from __future__ import annotations

import argparse
import sys

from kloudkart.db import connect, schema_for
from kloudkart.feed_contract import is_header_line
from kloudkart.pipeline_config import LANDING_ROOT
from kloudkart.report import environment_lines


def file_data_lines(path) -> int:
    """Data lines in a feed file: every line except a header line, as the job reads them."""
    lines = path.read_bytes().decode("utf-8").splitlines()
    return sum(1 for line in lines if not is_header_line(line))


def main() -> int:
    ap = argparse.ArgumentParser(description="Reconcile a run's feed against its tables.")
    ap.add_argument("--run", required=True, help="run name")
    args = ap.parse_args()
    schema = schema_for(args.run)
    folder = LANDING_ROOT / args.run
    files = {p.name: file_data_lines(p) for p in sorted(folder.glob("events_*.csv"))}
    results: list[tuple[str, bool, str]] = []
    with connect(schema) as conn:
        q = lambda sql: conn.execute(sql).fetchall()  # noqa: E731
        recorded = {name: int(n) for name, n in q("select file_name, sum(data_lines) from batch_files group by 1")}
        missing = sorted(set(files) - set(recorded))
        differ = sorted(n for n in files if n in recorded and recorded[n] != files[n])
        results.append(("every file processed", not missing, f"{len(files)} files, {len(missing)} not processed"))
        results.append(("data lines per file: database = file", not differ,
                        f"{len(differ)} files differ" + (f", first {differ[:3]}" if differ else "")))
        lines, inserted, dups, quar, repeats = q(
            "select coalesce(sum(lines_staged - header_lines), 0), coalesce(sum(inserted), 0), "
            "coalesce(sum(duplicates), 0), coalesce(sum(quarantined), 0), "
            "coalesce(sum(quarantine_repeats), 0) from batch_log")[0]
        feed_lines = sum(files.values())
        results.append(("data lines in the feed = data lines processed", feed_lines == lines,
                        f"{feed_lines} in files, {lines} processed"))
        results.append(("processed = inserted + duplicates + set aside + set aside again",
                        lines == inserted + dups + quar + repeats,
                        f"{lines} = {inserted} + {dups} + {quar} + {repeats}"))
        bad_cells = q("""
            with raw as (
                select date_trunc('minute', event_time) as minute, category,
                       count(*) filter (where kind = 'view') as v, count(*) filter (where kind = 'cart') as c,
                       count(*) filter (where kind = 'purchase') as p,
                       coalesce(sum(quantity * unit_price_ghs) filter (where kind = 'purchase'), 0) as val
                from raw_events group by 1, 2)
            select count(*) from raw full join scoreboard s using (minute, category)
            where (raw.v, raw.c, raw.p, raw.val) is distinct from (s.views, s.cart_adds, s.purchases, s.purchase_value)""")[0][0]
        results.append(("scoreboard = raw events, per minute and category", bad_cells == 0, f"{bad_cells} cells differ"))
        stored, keys, identities = q("select count(*), count(distinct event_key), "
                                     "count(distinct (event_id, content_hash)) from raw_events")[0]
        results.append(("no event stored twice", stored == keys == identities,
                        f"{stored} rows, {keys} keys, {identities} (event_id, content) pairs"))
        kinds = q("select kind, count(*) from raw_events group by 1 order by 1")
        value = q("select coalesce(sum(quantity * unit_price_ghs), 0) from raw_events where kind = 'purchase'")[0][0]
        board = q("select sum(views), sum(cart_adds), sum(purchases), sum(purchase_value) from scoreboard")[0]
        reasons = q("select reason, count(*) from quarantine group by 1 order by 2 desc")
        batches = q("select count(*), max(committed_at) from batch_log")[0]

    print("\n".join(environment_lines()))
    print(f"# run: {args.run}; schema: {schema}; landing: {folder}")
    print(f"# batches: {batches[0]}; last committed: {batches[1]}")
    print()
    for name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name}  ({detail})")
    print()
    print("TOTALS")
    print(f"  feed files: {len(files)}; data lines: {feed_lines}")
    print(f"  events stored by kind: {dict((k, int(n)) for k, n in kinds)}")
    print(f"  purchase value, GHS: {value}")
    print(f"  scoreboard: views {board[0]}, cart adds {board[1]}, purchases {board[2]}, purchase value GHS {board[3]}")
    print(f"  set aside by reason: {dict((r, int(n)) for r, n in reasons)}")
    failed = sum(not ok for _, ok, _ in results)
    print()
    print("ALL PASSED" if not failed else f"{failed} FAILED")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
