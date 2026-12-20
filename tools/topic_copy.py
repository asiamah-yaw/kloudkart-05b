"""Copy the Kafka topic into files, and prove that a re-upload onto it sent true duplicates.

event_generator.py --replay re-publishes files from a folder. With --sink kafka the live run
writes no folder, and files from any other run hold other events (their event times come
from the clock when they were generated). So the replay source is made from the topic
itself: one file per batch_file, holding that batch_file's messages exactly as they are on
the topic (no header line, like the topic). Replaying those files re-sends the same lines,
with the same key and the same batch_file header (decisions/ADR-007-queue-swap.md).

Run on the host from the repository root, with the kafka profile up (needs kafka-python,
requirements.txt). Reads the topic from its first offset to its current end, as a plain
reader: no consumer group, so it commits no offsets and cannot move any job's position.
    python tools/topic_copy.py --out landing/kafka_topic_copy
        before the replay: writes the files (refuses an existing folder)
    python tools/topic_copy.py --check-against landing/kafka_topic_copy \
        --replay-log reports/logs/generator_kafka_replay_run1.log --run-number 1
        after the replay: every batch_file the replay log names must now hold each of its
        messages exactly twice as often as in the copy, and every other batch_file exactly
        as often; writes reports/topic_duplicates_kafka_run<N>.txt (refuses to overwrite)
No timings in its output.
"""
from __future__ import annotations

import argparse
import datetime as dt
import re
import sys
from collections import Counter
from pathlib import Path

from stack import REPO  # also puts jobs/ on the path
from kloudkart.feed_contract import FILE_NAME_PATTERN  # noqa: E402
from kloudkart.pipeline_config import BATCH_FILE_HEADER, KAFKA_TOPIC  # noqa: E402

BOOTSTRAP = "localhost:19092"      # the broker's address from the host (REDPANDA_KAFKA_PORT in docker-compose.yml)
POLL_MS = 1000
REPUBLISHED_LINE = re.compile(r"^\s+(events_\S+\.csv)\s+->\s+topic \S+ \((\d+) messages\)\s*$")


def read_topic() -> tuple[dict[str, list[tuple]], dict[int, tuple[int, int]]]:
    """batch_file -> [(timestamp, partition, offset, line)], and partition -> (first, end) offset."""
    try:
        from kafka import KafkaConsumer, TopicPartition
    except ImportError:
        sys.exit("STOPPED: needs kafka-python on the host: pip install kafka-python==3.0.11 (requirements.txt)")
    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=None, enable_auto_commit=False)
    consumer.topics()              # fetches the cluster's metadata, so the topic's partitions are known
    partitions = [TopicPartition(KAFKA_TOPIC, p) for p in sorted(consumer.partitions_for_topic(KAFKA_TOPIC) or [])]
    if not partitions:
        sys.exit(f"STOPPED: topic {KAFKA_TOPIC} not found on {BOOTSTRAP}")
    consumer.assign(partitions)
    consumer.seek_to_beginning(*partitions)
    first = consumer.beginning_offsets(partitions)
    end = consumer.end_offsets(partitions)
    by_file: dict[str, list[tuple]] = {}
    while any(consumer.position(tp) < end[tp] for tp in partitions):
        for records in consumer.poll(timeout_ms=POLL_MS).values():
            for m in records:
                if m.offset >= end[TopicPartition(m.topic, m.partition)]:
                    continue
                name = dict(m.headers).get(BATCH_FILE_HEADER, b"").decode("utf-8")
                by_file.setdefault(name, []).append((m.timestamp, m.partition, m.offset, m.value.decode("utf-8")))
    consumer.close()
    return by_file, {tp.partition: (first[tp], end[tp]) for tp in partitions}


def write_copy(out: Path) -> int:
    """Write one file per batch_file, its messages in the order they were sent."""
    if out.exists():
        print(f"STOPPED: {out} already exists; choose another folder")
        return 2
    by_file, offsets = read_topic()
    bad = [name for name in by_file if not FILE_NAME_PATTERN.match(name)]
    if bad:
        print(f"STOPPED: messages without a valid batch_file header: {bad[:3]}")
        return 1
    out.mkdir(parents=True)
    for name, messages in sorted(by_file.items()):
        lines = [line for *_, line in sorted(messages)]
        (out / name).write_bytes(("\n".join(lines) + "\n").encode("utf-8"))
    print(f"topic {KAFKA_TOPIC}: " + ", ".join(f"partition {p} offsets {a} to {b}" for p, (a, b) in offsets.items()))
    print(f"wrote {len(by_file)} files, {sum(len(m) for m in by_file.values())} lines, to {out}")
    print("DONE")
    return 0


def check_duplicates(copy: Path, replay_log: Path, run_number: int) -> int:
    """Compare the topic now with the copy taken before the replay; write the report."""
    report = REPO / "reports" / f"topic_duplicates_kafka_run{run_number}.txt"
    if report.exists():
        print(f"STOPPED: reports/{report.name} already exists; use the next --run-number")
        return 2
    raw = replay_log.read_bytes()
    log = raw.decode("utf-16") if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else raw.decode("utf-8-sig")
    replayed = {m.group(1) for m in map(REPUBLISHED_LINE.match, log.splitlines()) if m}
    before = {p.name: Counter(p.read_bytes().decode("utf-8").splitlines()) for p in sorted(copy.glob("events_*.csv"))}
    by_file, offsets = read_topic()
    now = {name: Counter(line for *_, line in messages) for name, messages in by_file.items()}
    doubled = [n for n in sorted(replayed) if now.get(n) == Counter({k: 2 * v for k, v in before.get(n, {}).items()})]
    unchanged = [n for n in sorted(set(before) - replayed) if now.get(n) == before[n]]
    new_files = sorted(set(now) - set(before))
    checks = [
        ("every batch_file the replay names is on the topic exactly twice as often as before, line for line",
         len(doubled) == len(replayed), f"{len(doubled)} of {len(replayed)} batch_files"),
        ("every other batch_file is unchanged", len(unchanged) == len(set(before) - replayed),
         f"{len(unchanged)} of {len(set(before) - replayed)} batch_files"),
        ("no batch_file that was not there before", not new_files, f"{len(new_files)} new"),
    ]
    failed = sum(not ok for _, ok, _ in checks)
    out = [f"# report: {report.stem}",
           f"# written (UTC): {dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')}",
           f"# command: python tools/topic_copy.py --check-against {copy.relative_to(REPO).as_posix()} "
           f"--replay-log {replay_log.relative_to(REPO).as_posix()} --run-number {run_number}",
           f"# source: topic {KAFKA_TOPIC} read from its first offset, without a consumer group; "
           "no timings in this report",
           "# partitions: " + ", ".join(f"{p} offsets {a} to {b}" for p, (a, b) in offsets.items()), "",
           f"messages before the replay (the copy): {sum(sum(c.values()) for c in before.values())} "
           f"in {len(before)} batch_files",
           f"messages now: {sum(sum(c.values()) for c in now.values())} in {len(now)} batch_files",
           f"batch_files the replay log names: {len(replayed)}", "",
           *[f"{'PASS' if ok else 'FAIL'}  {name}  ({detail})" for name, ok, detail in checks], "",
           "ALL PASSED" if not failed else f"{failed} FAILED"]
    report.write_text("\n".join(out) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote reports/{report.name}")
    print("DONE" if not failed else f"{failed} FAILED")
    return 1 if failed else 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Copy the topic into files, or check a replay against that copy.")
    ap.add_argument("--out", type=Path, help="folder to write the copy to, for example landing/kafka_topic_copy")
    ap.add_argument("--check-against", type=Path, help="a copy made before the replay")
    ap.add_argument("--replay-log", type=Path, help="with --check-against: the generator's log of the replay")
    ap.add_argument("--run-number", type=int, help="with --check-against: number of the report to write")
    args = ap.parse_args()
    if args.out and not args.check_against:
        return write_copy(REPO / args.out)
    if args.check_against and args.replay_log and args.run_number and not args.out:
        return check_duplicates(REPO / args.check_against, REPO / args.replay_log, args.run_number)
    print("STOPPED: give --out, or --check-against with --replay-log and --run-number")
    return 2


if __name__ == "__main__":
    sys.exit(main())
