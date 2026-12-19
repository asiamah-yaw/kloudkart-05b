# Landed-to-queryable latency report

Author: Yaw Omari Asiamah. Date: 2026-12-19.

## Target

Every feed file's rows queryable in PostgreSQL within **30 seconds** of the file landing in the folder, shown on a real run (brief, constraint 4).

## Method

- **Hardware / container spec:** the Spark container pinned to **2 CPUs and 4 GiB** of memory by `docker-compose.yml`, read inside the container and printed in every report header. PostgreSQL 16 in its own container on the same laptop (Intel Core i7-10510U, Windows 11, Docker Desktop).
- **What was timed, from which event to which event:** from the file's modification time in the landing folder (Spark's `_metadata.file_modification_time`, the moment the generator finished writing it) to the moment the batch SQL finished, as the last step before its transaction commits (`clock_timestamp()` in `sql/003_process_batch.sql`). The commit itself follows within milliseconds, so the figure can understate by that much. Both times are stored per file in `batch_files`, and its generated column `landed_to_queryable` is their difference. The database clock and the container clocks were checked to agree within 1 second before each run (`tools/run_all.py start`).
- **Runs, warm or cold, and which figure is reported:** one live run, `live`. The job was started first (13:59:19 UTC), then the generator ran for 20 minutes from 14:02:06 UTC at its normal pace (cohort_1, a file every 3 seconds). So the job was warm before the first file landed. The window reported here runs from 14:02:00 to 14:13:16 UTC. At 14:13:15 the job was stopped on purpose to test the freshness alert (see `freshness_alert.md`); that stretch is reported separately below. Median, 95th percentile and worst are given, over every file in the window.
- **How to reproduce:**
  1. `python tools/run_all.py start --run live`
  2. `python event_generator.py --cohort cohort_1 --out landing/live --minutes 20` (in a second window)
  3. `python tools/save_report.py --name latency_live --run 1 latency_report.py --run live --since <start> --until <end>`

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Normal feed, job running (218 files, 17,084 rows) | 1 | 5.0 s | 10.7 s | 12.9 s | **Yes**, 0 of 218 files over 30 s |
| Job stopped for 3 to 4 minutes, then restarted | 1 | not measured as a distribution | | 241.4 s | **No**, by design: this was the alert test |

Source for the first row: `reports/latency_live_run1.txt`. Source for the second: `reports/alert_live_run1.txt`, whose worst committed figure (241.4 s) is the file that waited through the stop.

**What a batch spends its time on** (median of 128 batches in the window, `reports/latency_live_run1.txt`): 1.05 s in total, of which 0.60 s in Spark (reading and parsing the files), 0.003 s copying rows into PostgreSQL and 0.020 s in the batch SQL. Most of a file's wait is the trigger interval (a new batch starts every 5 s), not the work.

**Normal feed rate:** 31,538 rows over the 20-minute run, 31,538 / 1,200 s = 26.3 events per second (`reports/logs/generator_live_run1.log`).

**The whole run is accounted for:** all 399 files and 31,538 data lines were processed, nothing lost and nothing stored twice, including across the stop and restart (`reports/reconcile_live_run1.txt`).

**Under load** (same machine, 3-minute steps, one report per step): the target held up to 200 events per second (worst 29.4 s, `reports/load_r200_run1.txt`) and first failed at 240 (9 of 539 files over 30 s, `reports/load_r240_run1.txt`). The full table and the verdict are in `decisions/ADR-004-is-spark-justified.md`.

## Before / after

No before/after pair was recorded as a report. The one change that affected speed (indexes on the batch SQL's working tables) was made before any recorded run, so every figure above is from the final code.

## Caveats

- **One normal run.** The figures come from one 11-minute window of one run. The load test repeated the 160 events per second step and the worst file moved from 29.6 s to 23.6 s (`reports/load_r160_run1.txt`, `reports/load_r160_run2.txt`), so single-run worst figures vary by several seconds.
- **The worst-case wait has a floor.** With a 5-second trigger, a file can wait up to 5 seconds before its batch even starts, plus the time of the batch in progress.
- **Landed means finished writing.** A file is timed from its modification time. A file that the generator wrote slowly is timed from when it was finished, not from when it started.
- **A laptop, not a server.** Other programs were running on the same laptop. The container limits cap what Spark may use, but they do not guarantee it gets all of it.
- **A stopped job breaks the target, as it must.** Freshness depends on the job running. That is what the freshness alert is for: in the live run it fired 45 seconds after the job stopped (`reports/alert_live_run1.txt`).
