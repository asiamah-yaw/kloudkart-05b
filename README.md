# Kloud Kart Lab 5B: live shopper activity

Author: Yaw Omari Asiamah
Date: 2026-12-19

A Spark Structured Streaming job reads the web team's shopper-event feed (CSV micro-batches dropped into a folder) as the files land, and writes every event once into PostgreSQL, with live per-category scoreboards. It is duplicate-safe against a re-uploaded afternoon and late files, keeps rows it cannot use in a quarantine table with a reason, and makes each file queryable within 30 seconds of landing. Every number in the documents below names the report file in `reports/` that produced it.

## Where everything is

| Deliverable | File |
|---|---|
| 1. Diagnosis of the feed | [`data_findings.md`](data_findings.md) |
| 2. The streaming job | [`jobs/stream_events.py`](jobs/stream_events.py), with its package [`jobs/kloudkart/`](jobs/kloudkart/) |
| 2. The SQL for every table it writes | [`sql/001_tables.sql`](sql/001_tables.sql) (tables), [`sql/002_product_reference.sql`](sql/002_product_reference.sql) (product list), [`sql/003_process_batch.sql`](sql/003_process_batch.sql) (the per-batch transaction and the per-minute scoreboard), [`sql/004_scoreboard_5min.sql`](sql/004_scoreboard_5min.sql) (the 5-minute scoreboard) |
| 3. ADR: writing to PostgreSQL | [`decisions/ADR-001-writing-to-postgresql.md`](decisions/ADR-001-writing-to-postgresql.md) |
| 3. ADR: duplicate safety, raw events and scoreboard | [`decisions/ADR-002-duplicate-safety.md`](decisions/ADR-002-duplicate-safety.md) |
| 3. ADR: late data | [`decisions/ADR-003-late-data.md`](decisions/ADR-003-late-data.md) |
| 3. Latency report | [`latency_report.md`](latency_report.md) |
| 4. Load test and "Is Spark justified at this volume?" | [`decisions/ADR-004-is-spark-justified.md`](decisions/ADR-004-is-spark-justified.md), tool [`tools/load_test.py`](tools/load_test.py) |
| 5. Freshness alert | [`freshness_alert.md`](freshness_alert.md), tool [`tools/freshness_watch.py`](tools/freshness_watch.py) |
| 6. Runbook | [`runbook.md`](runbook.md) |
| 6. Post-mortem | [`postmortem.md`](postmortem.md) |
| 7. Memo to Nana | [`client_memo.md`](client_memo.md) |
| 8. Improvement beyond the brief | [`improvement.md`](improvement.md), built as [`sql/005_cart_watch.sql`](sql/005_cart_watch.sql) |
| Versions and course-bundle checksums | [`VERSIONS.md`](VERSIONS.md) |

The stretch work (swapping the folder for a queue) was not done.

## How the pieces fit

1. The generator writes `landing/<run>/events_*.csv`.
2. `jobs/stream_events.py` (in the Spark container) picks up new files every 5 seconds, reads each line as text, parses and checks it ([`jobs/kloudkart/parse.py`](jobs/kloudkart/parse.py)), and hands the batch to [`jobs/kloudkart/writer.py`](jobs/kloudkart/writer.py).
3. The writer copies the batch into a staging table and calls `process_batch` (`sql/003_process_batch.sql`) in one transaction: it skips a batch already done, sets aside unusable rows with a reason, inserts each event once under its key, and adds only the newly inserted rows to the scoreboards.
4. Spark's checkpoint (`checkpoints/<run>/`) remembers which files belong to each batch, so a restart redoes exactly an unfinished batch.
5. Each run has its own database schema `kk_<run>`, landing folder and checkpoint, so tests never touch each other.

## Setup

Needs Docker and Python 3 on the host (no packages beyond the standard library).

1. Copy `.env.example` to `.env` and fill in your own values. `.env` is listed in `.gitignore` and is never committed; no password appears anywhere else.
2. Start the stack: `docker compose up -d --build`. For the freshness alert, also `docker compose --profile alerts up -d` (inbox at http://localhost:8025).
3. Record the environment: `python tools/env_check.py` writes `reports/env_check.txt`.

## Run order

Every command runs from the repository root on the host. Commands that run a job in the Spark container go through `tools/save_report.py`, which saves what the job prints to `reports/<name>_run<N>.txt` with a header (command, time, container CPU and memory) and refuses to overwrite an earlier report.

| Step | Command | Output |
|---|---|---|
| Check the Spark features the job relies on | `python tools/save_report.py --name smoke_stream_features --run 1 --runner spark-submit smoke_stream_features.py` | `reports/smoke_stream_features_run1.txt` |
| Profile the feed (diagnosis) | `python tools/save_report.py --name feed_profile --run <N> profile_feed.py --cohort <label>=<first>-<last>` (the exact cohorts are in each report's header) | `reports/feed_profile_run<N>.txt` |
| Freeze the profiled feed | `python tools/snapshot_feed.py --profile reports/feed_profile_run2.txt --run 1` | `evidence/feed_snapshot_run1.zip` |
| Start the job on a run | `python tools/run_all.py start --run main` (applies every `sql/NNN_*.sql` in order, then starts the job) | `checkpoints/main/job.log` |
| Feed it | `python event_generator.py --cohort cohort_1 --out landing/main --minutes 20` | `landing/main/` |
| Re-upload an afternoon | `python event_generator.py --replay landing/main --out landing/main` | more files in `landing/main/` |
| Check the job | `python tools/run_all.py status --run main` | HEALTHY, STUCK or STOPPED |
| Watch freshness | `python tools/freshness_watch.py --run main` (in its own window) | `checkpoints/main/freshness.log`, emails |
| Prove the numbers | `python tools/save_report.py --name reconcile_main --run <N> reconcile.py --run main` | `reports/reconcile_main_run<N>.txt` |
| Prove a scoreboard | `python tools/save_report.py --name check_board_<run> --run <N> check_board.py --run <run> --table scoreboard_5min` | `reports/check_board_<run>_run<N>.txt` |
| Latency for a window | `python tools/save_report.py --name latency_<run> --run <N> latency_report.py --run <run> --since <UTC> --until <UTC>` | `reports/latency_<run>_run<N>.txt` |
| Alert evidence | `python tools/alert_evidence.py --run <run> --run-number <N>` | `reports/alert_<run>_run<N>.txt` |
| One load-test step | `python tools/load_test.py --rate <events per second> --minutes 3 --run-number <N>` | `reports/load_r<rate>_run<N>.txt` |
| Cart watch evidence | `python tools/cart_watch_evidence.py --run main --run-number <N>` | `reports/cart_watch_main_run<N>.txt` |
| Stop the job | `python tools/run_all.py stop --run main` | stops after the current batch |

The runs behind the documents: `main` (20-minute feed, then a re-upload), `drill` (drill 1 rehearsal), `live` (latency and alert), `drill2` (drill 2 rehearsal), and one `load_r<rate>_<n>` run per load-test step. Every figure was measured with the Spark container pinned to 2 CPUs and 4 GiB.

## Rules this repository keeps

- No password, token or connection string anywhere but `.env`, which is never committed. Code reads credentials from the environment and never prints them.
- The course files (`event_generator.py`, `docker-compose.yml`, `spark/Dockerfile`, `.env.example`) are unchanged; their checksums are in `VERSIONS.md`.
- Reports are never edited or overwritten: a new run gets a new number.
- Feed files and checkpoints are runtime data and are not committed; the profiled feed is frozen in `evidence/`.

## Use of AI

I used AI as a thinking partner for architecture decisions, prioritisation and reviewing trade-offs, and to draft the code and documents. Every design choice was mine. I ran every command, every measurement and proof comes from my own runs, and I reviewed and approved every file before committing it.
