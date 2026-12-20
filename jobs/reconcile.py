"""Reconcile a run's feed files against its tables: nothing lost, nothing counted twice.

Runs in the Spark container with plain Python, through the report saver:
    python tools/save_report.py --name reconcile_main --run 1 reconcile.py --run main
    python tools/save_report.py --name reconcile_kafka --run 1 reconcile.py --run kafka --source kafka

Checks, each PASS or FAIL (the job exits non-zero if any fails):
1. Every feed file in landing/<run>/ was processed, and the data lines the database
   recorded for it equal the data lines counted in the file itself. With --source kafka
   there is no folder: the expected messages per batch_file come from the generator's own
   logs in checkpoints/<run>/generator_*.log (it prints every batch_file it publishes and
   its row count, and every file it re-publishes), and the topic must carry no header lines.
2. Data lines in = inserted + duplicates + set aside + set aside again, over all batches.
3. The scoreboard equals the raw events, per minute and category and in total.
4. No event is stored twice: one row per event_key and per (event_id, content).
Then prints the totals Nana would read: events by kind, purchase value, rows set aside by reason.
"""
from __future__ import annotations

import argparse
import re
import sys

from kloudkart.db import connect, schema_for
from kloudkart.feed_contract import is_header_line
from kloudkart.pipeline_config import CHECKPOINT_ROOT, LANDING_ROOT
from kloudkart.report import environment_lines


# What event_generator.py prints per batch_file with --sink kafka: a live batch, a re-published one.
PUBLISHED_LINE = re.compile(r"^\s+(events_\S+\.csv)\s+\((\d+) rows\)\s*$")
REPUBLISHED_LINE = re.compile(r"^\s+(events_\S+\.csv)\s+->\s+topic \S+ \((\d+) messages\)\s*$")
UTF16_BOMS = (b"\xff\xfe", b"\xfe\xff")


def file_data_lines(path) -> int:
    """Data lines in a feed file: every line except a header line, as the job reads them."""
    lines = path.read_bytes().decode("utf-8").splitlines()
    return sum(1 for line in lines if not is_header_line(line))


def committed_copy(run: str, log) -> str:
    """Where a generator log read from checkpoints/<run>/ is committed: checkpoints are never
    committed, so each log is copied to reports/logs/ under this name before the commit."""
    return f"reports/logs/generator_{run}_{log.name.removeprefix('generator_')}"


def log_text(path) -> str:
    """A saved generator log as text, whether the shell wrote it as UTF-8 or UTF-16."""
    raw = path.read_bytes()
    return raw.decode("utf-16") if raw[:2] in UTF16_BOMS else raw.decode("utf-8-sig")


def published_messages(logs: list) -> dict[str, int]:
    """batch_file -> messages the generator published under it, over every log given."""
    expected: dict[str, int] = {}
    for log in logs:
        for line in log_text(log).splitlines():
            match = PUBLISHED_LINE.match(line) or REPUBLISHED_LINE.match(line)
            if match:
                expected[match.group(1)] = expected.get(match.group(1), 0) + int(match.group(2))
    return expected


def main() -> int:
    ap = argparse.ArgumentParser(description="Reconcile a run's feed against its tables.")
    ap.add_argument("--run", required=True, help="run name")
    ap.add_argument("--source", choices=("folder", "kafka"), default="folder")
    args = ap.parse_args()
    schema = schema_for(args.run)
    folder = LANDING_ROOT / args.run
    kafka = args.source == "kafka"
    logs = sorted((CHECKPOINT_ROOT / args.run).glob("generator_*.log")) if kafka else []
    if kafka and not logs:
        print(f"STOPPED: no generator_*.log in {CHECKPOINT_ROOT / args.run}", file=sys.stderr)
        return 2
    files = published_messages(logs) if kafka else {p.name: file_data_lines(p) for p in sorted(folder.glob("events_*.csv"))}
    unit, origin = ("batch_file", "generator logs") if kafka else ("file", "file")
    results: list[tuple[str, bool, str]] = []
    with connect(schema) as conn:
        q = lambda sql: conn.execute(sql).fetchall()  # noqa: E731
        recorded = {name: int(n) for name, n in q("select file_name, sum(data_lines) from batch_files group by 1")}
        missing = sorted(set(files) - set(recorded))
        differ = sorted(n for n in files if n in recorded and recorded[n] != files[n])
        results.append((f"every {unit} {'in the generator logs ' if kafka else ''}processed", not missing,
                        f"{len(files)} {unit}s, {len(missing)} not processed"))
        results.append((f"{'messages' if kafka else 'data lines'} per {unit}: database = {origin}", not differ,
                        f"{len(differ)} {unit}s differ" + (f", first {differ[:3]}" if differ else "")))
        lines, inserted, dups, quar, repeats, headers = q(
            "select coalesce(sum(lines_staged - header_lines), 0), coalesce(sum(inserted), 0), "
            "coalesce(sum(duplicates), 0), coalesce(sum(quarantined), 0), "
            "coalesce(sum(quarantine_repeats), 0), coalesce(sum(header_lines), 0) from batch_log")[0]
        feed_lines = sum(files.values())
        if kafka:
            results.append(("no header lines on the topic", headers == 0, f"{headers} header lines"))
            results.append(("messages published = data lines processed", feed_lines == lines,
                            f"{feed_lines} published, {lines} processed"))
        else:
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
    if kafka:
        print(f"# run: {args.run}; schema: {schema}; source: Kafka topic")
        for log in logs:
            print(f"# expected counts from {log.relative_to(CHECKPOINT_ROOT.parent).as_posix()}, "
                  f"committed as {committed_copy(args.run, log)}")
    else:
        print(f"# run: {args.run}; schema: {schema}; landing: {folder}")
    print(f"# batches: {batches[0]}; last committed: {batches[1]}")
    print()
    for name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name}  ({detail})")
    print()
    print("TOTALS")
    print(f"  {'batch_files' if kafka else 'feed files'}: {len(files)}; "
          f"{'messages' if kafka else 'data lines'}: {feed_lines}")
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
