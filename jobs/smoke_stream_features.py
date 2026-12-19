"""Smoke test of every Spark feature the streaming job will rely on, on a tiny case.

Run in the Spark container through the report saver:
    python tools/save_report.py --name smoke_stream_features --run 1 --runner spark-submit \
        smoke_stream_features.py

Each check prints PASS or FAIL and the job exits non-zero if any fails:
1. The text file source reads a bind-mounted folder and gives each line with
   its file's path and modification time (_metadata), used for "landed" time.
2. Files whose names start with "." or "_" are skipped (the generator writes
   ".<name>.partial" before renaming).
3. Windows line endings leave no carriage return in a value.
4. Splitting on commas outside quotes keeps a quoted "1,240.00" whole, and a
   short row stays short.
5. try_to_timestamp and timestamp_millis read the feed's four valid time forms
   and give null, not an error, for the invalid ones.
6. A JDBC write to PostgreSQL works with the environment's credentials, which
   are never printed.
Works only under checkpoints/smoke_stream_features_<stamp>/ (not committed).
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import psycopg
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kloudkart.report import environment_lines

CHECKPOINT_ROOT = Path(os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints"))
SPLIT_OUTSIDE_QUOTES = r',(?=(?:[^"]*"[^"]*")*[^"]*$)'
SMOKE_TABLE = "smoke_jdbc_check"
MTIME_TOLERANCE_S = 300

HEADER = "event_id,event_time,session_id,customer_id,product_id,category,event_type,quantity,unit_price,currency,device,city"
VISIBLE_LINES = [
    HEADER,
    "e-1,2026-12-19 10:00:00,s-1,c-1,9001,Fashion,view,1,25.00,GHS,android,Accra",
    'e-2,2026-12-19T10:00:01+00:00,s-1,,9002,Fashion,purchase,1,"1,240.00",GHS,ios,Tema',
    "e-3,1797616800000,s-2",
]
TIME_CASES = {
    "2026-12-19 10:00:00": True, "2026-12-19T10:00:01+00:00": True, "1797616800000": True,
    "19/12/2026 10:00": True, "0000-00-00 00:00:00": False, "2026-13-45 99:99:99": False,
    "not_a_date": False, "": False,
}


def parse_time(col):
    """The four valid forms of event_time; null for anything else (no error under ANSI mode)."""
    return F.coalesce(
        F.try_to_timestamp(col, F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(col, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")),
        F.try_to_timestamp(col, F.lit("dd/MM/yyyy HH:mm")),
        F.when(col.rlike(r"^\d{13}$"), F.timestamp_millis(col.try_cast("long"))),
    )


def main() -> int:
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S")
    root = CHECKPOINT_ROOT / f"smoke_stream_features_{stamp}"
    inbox = root / "input"
    inbox.mkdir(parents=True)
    (inbox / "events_000001_20261219T100000.csv").write_bytes(("\r\n".join(VISIBLE_LINES) + "\r\n").encode())
    (inbox / ".events_000002_20261219T100003.csv.partial").write_text(HEADER + "\nhidden-dot\n")
    (inbox / "_events_000003_20261219T100006.csv").write_text(HEADER + "\nhidden-underscore\n")

    spark = SparkSession.builder.appName("smoke_stream_features").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    results: list[tuple[str, bool, str]] = []
    collected: list = []

    lines = (spark.readStream.format("text").load(str(inbox))
             .select("value", F.col("_metadata.file_name").alias("file_name"),
                     F.col("_metadata.file_modification_time").alias("landed_at")))
    query = (lines.writeStream.trigger(availableNow=True)
             .option("checkpointLocation", str(root / "checkpoint"))
             .foreachBatch(lambda df, _batch: collected.extend(df.collect())).start())
    query.awaitTermination()

    names = {r.file_name for r in collected}
    values = [r.value for r in collected]
    results.append(("text source reads the bind mount", len(values) == len(VISIBLE_LINES), f"{len(values)} lines"))
    results.append(("hidden '.' and '_' files skipped", names == {"events_000001_20261219T100000.csv"}, str(sorted(names))))
    results.append(("no carriage return in a value", not any("\r" in v for v in values), ""))
    now = dt.datetime.now()
    landed = [r.landed_at for r in collected]
    fresh = all(lt is not None and abs((now - lt).total_seconds()) < MTIME_TOLERANCE_S for lt in landed)
    results.append(("file modification time present and recent", fresh, str(landed[:1])))

    split = spark.createDataFrame([(v,) for v in VISIBLE_LINES[1:]], "value string").select(
        F.split("value", SPLIT_OUTSIDE_QUOTES, -1).alias("cols")).collect()
    widths = [len(r.cols) for r in split]
    results.append(("split outside quotes: 12, 12, 3 columns", widths == [12, 12, 3], str(widths)))
    results.append(("quoted price kept whole", split[1].cols[8] == '"1,240.00"', split[1].cols[8]))

    times = spark.createDataFrame([(k,) for k in TIME_CASES], "t string").select(
        "t", parse_time(F.col("t")).alias("ts")).collect()
    parsed = {r.t: r.ts is not None for r in times}
    results.append(("time forms: valid parse, invalid give null", parsed == TIME_CASES, str(parsed)))

    url = f"jdbc:postgresql://{os.environ['PGHOST']}:{os.environ['PGPORT']}/{os.environ['PGDATABASE']}"
    (spark.createDataFrame([(1,), (2,), (3,)], "n int").write.format("jdbc").mode("overwrite")
     .option("url", url).option("dbtable", SMOKE_TABLE).option("driver", "org.postgresql.Driver")
     .option("user", os.environ["PGUSER"]).option("password", os.environ["PGPASSWORD"]).save())
    with psycopg.connect() as conn:
        count = conn.execute(f"select count(*) from {SMOKE_TABLE}").fetchone()[0]
        conn.execute(f"drop table {SMOKE_TABLE}")
    results.append(("JDBC write to PostgreSQL, read back with psycopg", count == 3, f"{count} rows"))
    spark.stop()

    print("\n".join(environment_lines()))
    print(f"# work folder: {root}")
    print()
    for name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""))
    failed = sum(not ok for _, ok, _ in results)
    print()
    print("ALL PASSED" if not failed else f"{failed} FAILED")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
