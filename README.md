# Kloud Kart Lab 5B: live shopper activity

Author: Yaw Omari Asiamah. Date: 2026-12-19.

A Spark Structured Streaming job, and a plain-Python engine that shares its parsing rules, write path and SQL, read the web team's shopper-event feed (CSV micro-batches dropped into a folder) as the files land, and write every event once into PostgreSQL, with live per-category scoreboards. Both are built and proven to store the same rows; the measured verdict in ADR-004 is that Spark is not justified at this volume, so the plain engine is the one recommended to run, and the Spark job is the brief's required pipeline and the fallback. It is duplicate-safe against a re-uploaded afternoon and late files, keeps rows it cannot use in a quarantine table with a reason, and makes each file queryable within 30 seconds of landing. Every number in the documents below names the report file in `reports/` that produced it.

## Where everything is

| Deliverable | File |
|---|---|
| 1. Diagnosis of the feed | [`data_findings.md`](data_findings.md) |
| 2. The streaming job | [`jobs/stream_events.py`](jobs/stream_events.py) (Spark), [`jobs/poll_events.py`](jobs/poll_events.py) (plain engine), with their shared package [`jobs/kloudkart/`](jobs/kloudkart/) |
| 2. The SQL for every table it writes | [`sql/001_tables.sql`](sql/001_tables.sql) (tables), [`sql/002_product_reference.sql`](sql/002_product_reference.sql) (product list), [`sql/003_process_batch.sql`](sql/003_process_batch.sql) (the per-batch transaction and the per-minute scoreboard), [`sql/004_scoreboard_5min.sql`](sql/004_scoreboard_5min.sql) (the 5-minute scoreboard) |
| 3. ADR: writing to PostgreSQL | [`decisions/ADR-001-writing-to-postgresql.md`](decisions/ADR-001-writing-to-postgresql.md) |
| 3. ADR: duplicate safety, raw events and scoreboard | [`decisions/ADR-002-duplicate-safety.md`](decisions/ADR-002-duplicate-safety.md) |
| 3. ADR: late data | [`decisions/ADR-003-late-data.md`](decisions/ADR-003-late-data.md) |
| ADR: shipping a scoreboard change (drill 2) | [`decisions/ADR-005-scoreboard-changes.md`](decisions/ADR-005-scoreboard-changes.md) |
| ADR: which faulty rows are kept or set aside | [`decisions/ADR-006-row-level-rules.md`](decisions/ADR-006-row-level-rules.md) |
| 3. Latency report | [`latency_report.md`](latency_report.md) |
| 4. Load test and "Is Spark justified at this volume?" | [`decisions/ADR-004-is-spark-justified.md`](decisions/ADR-004-is-spark-justified.md), tool [`tools/load_test.py`](tools/load_test.py) |
| 5. Freshness alert | [`freshness_alert.md`](freshness_alert.md), tool [`tools/freshness_watch.py`](tools/freshness_watch.py) |
| 6. Runbook | [`runbook.md`](runbook.md) |
| 6. Post-mortem | [`postmortem.md`](postmortem.md) |
| 7. Memo to Nana | [`client_memo.md`](client_memo.md) |
| 8. Improvement beyond the brief | [`improvement.md`](improvement.md), built as [`sql/005_cart_watch.sql`](sql/005_cart_watch.sql) |
| Daily purchases, to check against Finance | [`sql/006_daily_purchases.sql`](sql/006_daily_purchases.sql) (a view), tool [`tools/daily_purchases.py`](tools/daily_purchases.py), `runbook.md` section 10 |
| Stretch: ADR on swapping the folder for a queue | [`decisions/ADR-007-queue-swap.md`](decisions/ADR-007-queue-swap.md); the same Spark job with `--source kafka`, tool [`tools/topic_copy.py`](tools/topic_copy.py) |
| Versions and course-bundle checksums | [`VERSIONS.md`](VERSIONS.md) |

The stretch work (swapping the folder for a queue) is done: the same Spark job reads the Kafka topic with one new option, lands the same tables with the same guarantees, and a re-upload onto the topic is proven duplicate-safe (run `kafka` below). Whether and when Kloud Kart should swap is answered in [`decisions/ADR-007-queue-swap.md`](decisions/ADR-007-queue-swap.md): not now; plan it as traffic heads for 1,800 events per second, the flip point in [`decisions/ADR-004-is-spark-justified.md`](decisions/ADR-004-is-spark-justified.md).

## How the pieces fit

1. The generator writes `landing/<run>/events_*.csv`.
2. `jobs/stream_events.py` (in the Spark container) picks up new files every 5 seconds, reads each line as text, parses and checks it ([`jobs/kloudkart/parse.py`](jobs/kloudkart/parse.py)), and hands the batch to [`jobs/kloudkart/writer.py`](jobs/kloudkart/writer.py).
3. The writer copies the batch into a staging table and calls `process_batch` (`sql/003_process_batch.sql`) in one transaction: it skips a batch already done, sets aside unusable rows with a reason, inserts each event once under its key, and adds only the newly inserted rows to the scoreboards.
4. A file is read only once it has been unchanged for 6 seconds ([`jobs/kloudkart/settle.py`](jobs/kloudkart/settle.py)): the plain engine skips unsettled files; the Spark job copies settled files into `checkpoints/<run>/ready/` and reads only that. Which files are done is recorded in `batch_files`, in the same transaction as the rows; Spark's checkpoint (`checkpoints/<run>/spark/`) also records which files belong to each batch. Either way a restart redoes exactly an unfinished batch.
5. Each run has its own database schema `kk_<run>`, landing folder and checkpoint, so tests never touch each other.
6. With `--source kafka` (ADR-007), the Spark job reads the topic `shopper-events` instead of a folder: one message is one line, its `batch_file` header is the file name and its timestamp the landing time. Steps 2 and 3 are the same, without the settle rule.

## Setup

Needs Docker and Python 3 on the host, standard library only, except `kafka-python==3.0.11` for the queue swap alone (the packages the jobs use are pinned in [`requirements.txt`](requirements.txt) and installed by the course's `spark/Dockerfile`); every report here was made with host Python 3.15.2 (each report's header says so). The Spark container brings its own Python 3.10.12, Java 17 and Spark 4.1.3.

1. Copy `.env.example` to `.env` and fill in your own values. `.env` is listed in `.gitignore` and is never committed; no password appears anywhere else.
2. Start the stack: `docker compose up -d --build`. For the freshness alert, also `docker compose --profile alerts up -d` (inbox at http://localhost:8025).
3. Record the environment: `python tools/env_check.py` writes `reports/env_check.txt`.

## Run order

Every command runs from the repository root on the host. Commands that run a job in the Spark container go through `tools/save_report.py`, which saves what the job prints to `reports/<name>_run<N>.txt` with a header (command, time, container CPU and memory) and refuses to overwrite an earlier report.

**1. Reference data for the diagnosis**, built once from the generator's first feeds (its outputs are committed, so a fresh clone can skip this):

| Step | Command | Output |
|---|---|---|
| Profile the feed (diagnosis) | `python tools/save_report.py --name feed_profile --run <N> profile_feed.py --cohort <label>=<first>-<last>`, one `--cohort` per group of files. The profile behind `data_findings.md` was: `python tools/save_report.py --name feed_profile --run 6 profile_feed.py --cohort dev=2-61 --cohort normal_rerun=63-122 --cohort normal_new=123-461 --cohort replay=462-690` (its report header also records a `--note`) | `reports/feed_profile_run<N>.txt` |
| Freeze the profiled feed | `python tools/snapshot_feed.py --profile reports/feed_profile_run2.txt --run 1` | `evidence/feed_snapshot_run1.zip` |
| Derive the product reference | `python tools/make_product_reference.py --first 123 --last 461` (refuses to overwrite) | `sql/002_product_reference.sql` |

**2. A normal run, in this order:**

| Step | Command | Output |
|---|---|---|
| Check the Spark features the job relies on | `python tools/save_report.py --name smoke_stream_features --run 1 --runner spark-submit smoke_stream_features.py` | `reports/smoke_stream_features_run1.txt` |
| Start the job on a run | `python tools/run_all.py start --run main` (applies every `sql/NNN_*.sql` in order, then starts the job) | `checkpoints/main/job.log` |
| Feed it | `python event_generator.py --cohort cohort_1 --out landing/main --minutes 20` | `landing/main/` |
| Re-upload an afternoon | `python event_generator.py --replay landing/main --out landing/main` | more files in `landing/main/` |
| Check the job | `python tools/run_all.py status --run main` | HEALTHY, STUCK or STOPPED |
| Watch freshness | `python tools/freshness_watch.py --run main` (in its own window) | `checkpoints/main/freshness.log`, emails |
| Prove the numbers | `python tools/save_report.py --name reconcile_main --run <N> reconcile.py --run main` | `reports/reconcile_main_run<N>.txt` |
| Prove a scoreboard | `python tools/save_report.py --name check_board_<run> --run <N> check_board.py --run <run> --table scoreboard_5min` | `reports/check_board_<run>_run<N>.txt` |
| Latency for a window | `python tools/save_report.py --name latency_<run> --run <N> latency_report.py --run <run> --since <UTC> --until <UTC>` | `reports/latency_<run>_run<N>.txt` |
| Alert evidence | `python tools/alert_evidence.py --run <run> --run-number <N>` | `reports/alert_<run>_run<N>.txt` |
| Cart watch evidence | `python tools/cart_watch_evidence.py --run main --run-number <N>` | `reports/cart_watch_main_run<N>.txt` |
| Stop the job | `python tools/run_all.py stop --run main` | stops after the current batch |

**3. The queue swap (stretch, ADR-007)**, on its own run `kafka`, in this order:

| Step | Command | Output |
|---|---|---|
| Install the Kafka client on the host | `pip install kafka-python==3.0.11` | |
| Start the broker | `docker compose --profile kafka up -d` | |
| Create the topic, 3 partitions | `docker compose exec -T redpanda rpk topic create shopper-events -p 3` | |
| Record its settings and retention | `docker compose exec -T redpanda rpk topic describe shopper-events -a` | `reports/logs/topic_describe_kafka_run1.txt` |
| Start the job on the topic | `python tools/run_all.py start --run kafka --source kafka` | `checkpoints/kafka/job.log` |
| Feed it, saving the generator's log | `python -X utf8 event_generator.py --cohort cohort_1 --sink kafka --bootstrap localhost:19092 --topic shopper-events --minutes 10`, output to `checkpoints/kafka/generator_run1.log` | messages on the topic |
| Reconcile | `python tools/save_report.py --name reconcile_kafka --run <N> reconcile.py --run kafka --source kafka` | `reports/reconcile_kafka_run<N>.txt` |
| Latency, before the replay | `python tools/save_report.py --name latency_kafka --run <N> latency_report.py --run kafka --since <UTC> --until <UTC>` | `reports/latency_kafka_run<N>.txt` |
| Copy the topic into files, the replay source | `python tools/topic_copy.py --out landing/kafka_topic_copy` | `landing/kafka_topic_copy/` |
| Replay the re-upload onto the topic | `python -X utf8 event_generator.py --replay landing/kafka_topic_copy --sink kafka --bootstrap localhost:19092 --topic shopper-events`, output to `checkpoints/kafka/generator_replay_run1.log` | the same messages again |
| Prove they were true duplicates | `python tools/topic_copy.py --check-against landing/kafka_topic_copy --replay-log checkpoints/kafka/generator_replay_run1.log --run-number <N>` | `reports/topic_duplicates_kafka_run<N>.txt` |
| Reconcile again | as above, next `--run` number | `reports/reconcile_kafka_run<N>.txt` |
| Record the job's position and the broker's groups | the newest file in `checkpoints/kafka/spark/offsets/`; `docker compose exec -T redpanda rpk group list` | `reports/logs/checkpoint_offsets_kafka_run1.txt`, `reports/logs/kafka_groups_run1.txt` |
| Stop, then copy the logs to `reports/logs/` | `python tools/run_all.py stop --run kafka` | `reports/logs/generator_kafka_run1.log`, `generator_kafka_replay_run1.log`, `job_kafka.log` |

**4. Tests and drills**, each on its own run (its own folder and schema), in any order after a normal run works:

| Step | Command | Output |
|---|---|---|
| One load-test step | `python tools/load_test.py --rate <events per second> --minutes 3 --run-number <N> [--engine plain]` | `reports/load_r<rate>_run<N>.txt`, or `reports/plain_r<rate>_run<N>.txt` |
| Copy a run's feed into a new run | `python tools/copy_feed.py --from-run drill --run <new run>` (file times kept) | `landing/<new run>/` |
| Run the plain-Python engine instead of Spark | `python tools/run_all.py start --run <run> --engine plain` | `checkpoints/<run>/job.log` |
| Prove two runs stored the same rows | `python tools/save_report.py --name compare_<a>_<b> --run <N> compare_runs.py --run <a> --other <b>` | `reports/compare_<a>_<b>_run<N>.txt` |
| Header contract test | `python tools/plant_header_test.py --from-run drill --run <run> [--headerless]`, then start, reconcile and stop `<run>` | `reports/reconcile_<run>_run<N>.txt` |
| Drill 1: kill the container mid-batch | with the job, `tools/freshness_watch.py` and the generator running: `python tools/kill_mid_batch.py --run <run> --after-batch 10`, then follow `runbook.md` section 5 | `checkpoints/<run>/kill.log`, `status.log` |
| Half-written file test | create `landing/<run>`, start `<run>`, then `python tools/half_written_test.py --from-run drill --run <run>`, then reconcile and stop | `reports/reconcile_<run>_run<N>.txt` |

The runs behind the documents. Every figure was measured in the Spark container, pinned to 2 CPUs and 4 GiB; the plain engine runs in the same container.

| Run | Engine and code | What it shows | Reports |
|---|---|---|---|
| `main` | Spark, before the settle rule | 20-minute feed, then a re-upload; restarted on the final code without reading anything again | **`reconcile_main_run1`**, **`_run2`**, `_run3`, `_run4` (note 1), **`_run5`**, **`check_board_main_run1`**, **`cart_watch_main_run1`**, **`daily_purchases_main_run1`** |
| `drill` | Spark, before the settle rule | Drill 1 rehearsal without the alert | **`reconcile_drill_run1`** |
| `drillw` | Spark, final code | Drill 1 with the alert running, during a live feed (`postmortem.md`) | **`reconcile_drillw_run1`**, **`alert_drillw_run1`** |
| `live` | Spark, before the settle rule | Latency and alert, first measurement | **`latency_live_run1`**, **`alert_live_run1`**, **`reconcile_live_run1`** |
| `live2`, `liveplain` | Spark and plain, final code | Latency at normal pace, 15 minutes each | `latency_live2_run1`, **`latency_live2_run2`**, **`latency_liveplain_run1`**, **`reconcile_live2_run1`**, **`reconcile_liveplain_run1`** |
| `drill2` | Spark, before the settle rule | Drill 2 rehearsal | **`reconcile_drill2_run1`**, **`check_board_drill2_run1`** |
| `hdrtest`, `hdrtest2` | Spark | Header contract test (F-09), with and without a header | **`reconcile_hdrtest_run1`**, **`reconcile_hdrtest2_run2`** (note 2) |
| `plaindrill`, `plaindrill2`, `plaindrill3` | plain; plaindrill3 on the final code | The drill feed gives the same rows as Spark | `reconcile_plaindrill_run1`, `compare_drill_plaindrill_run1`, `compare_drill_plaindrill2_run1`, **`compare_drill_plaindrill3_run1`** |
| `settledrill`, `settledrill2` | Spark with the settle rule | The settle rule changes nothing else | `compare_drill_settledrill_run1` (FAIL, note 3), **`compare_drill_settledrill2_run1`**, `reconcile_settledrill2_run1`, `_run2` |
| `halfw`, `halfwplain` | Spark and plain, before the settle rule | Half-written file test (F-12): rows lost | `reconcile_halfw_run1` (note 4), **`reconcile_halfw_run2`**, **`reconcile_halfwplain_run1`** (both FAIL, as expected before the rule) |
| `halfws`, `halfwp`, `halfws2`, `halfwp2` | Spark and plain with the settle rule; `halfws2` and `halfwp2` on the final code | The same test, passing | `reconcile_halfws_run1`, `reconcile_halfwp_run1`, **`reconcile_halfws2_run1`**, **`reconcile_halfwp2_run1`** |
| `plainkill` | plain, final code | Killed mid-batch, restarted, nothing lost | **`reconcile_plainkill_run1`**, **`compare_drill_plainkill_run1`** |
| `load_r<rate>_<n>` | Spark | One run per load-test step | **`load_r<rate>_run4`** (final code); earlier runs in note 5, `load_r25_run5` in note 6 |
| `plain_r<rate>_1` | plain, final code | One run per load-test step | **`plain_r<rate>_run1`** |
| `kafka` | Spark on the Kafka topic, final code | The queue swap: a 10-minute feed, then a re-upload onto the topic (ADR-007) | **`reconcile_kafka_run1`**, **`_run2`**, **`latency_kafka_run1`**, **`topic_duplicates_kafka_run1`** |

Reports in **bold** are the current evidence: the ones the documents cite. The others are kept because reports are never deleted.

1. `reconcile_main_run3` and `_run4`: the restart failed at start, before any batch, while the settle rule was being built; the data was untouched.
2. `reconcile_hdrtest2_run1` was not saved: it ran before the batch had committed.
3. `settledrill` failed the comparison because the copy lost sub-second file times; fixed before `settledrill2`.
4. `reconcile_halfw_run1` covers 0 files: the job was started but the test was not run.
5. Spark load test, earlier runs: run1 and `load_r160_run2` shared the container with an idle job; run2, run3 and `load_r400_run1` to `load_r640_run1` are before the settle rule. `decisions/ADR-004-is-spark-justified.md` explains why only run4 is used.
6. `load_r25_run5` repeats the 25 events/s step on the final code, to show the report's current format (drain status, whether the generator kept up). Its figures are within the run-to-run spread; the ADR keeps run4. Earlier load reports end with the generator's own closing sentence, "Well short of the target means the generator itself is the bottleneck." The generator prints it after every run, whatever the rate; it is advice, not a result. In every one of those reports the rate achieved equals the rate asked.

Job logs for these runs are in `reports/logs/job_<run>.log`. The feed profiles behind `data_findings.md` are `reports/feed_profile_dev_run1.txt` (the 3-minute development run alone) and `reports/feed_profile_run1.txt` to `_run6.txt`; each names its cohorts in its header.

## Rules this repository keeps

- No password, token or connection string anywhere but `.env`, which is never committed. Code reads credentials from the environment and never prints them.
- The course files (`event_generator.py`, `docker-compose.yml`, `spark/Dockerfile`, `.env.example`) are unchanged; their checksums are in `VERSIONS.md`.
- Reports are never edited or overwritten: a new run gets a new number.
- Feed files and checkpoints are runtime data and are not committed; the profiled feed is frozen in `evidence/`.
- `customer_id` (with `session_id` and `city`) identifies a shopper, so it is treated as personal data even though it is a code, not a name. Every id in this repository comes from the web team's simulator, so none belongs to a real person. It is stored in `raw_events` and `quarantine` because a purchase must be traceable to its row, but no report, log or document prints one: a search of `reports/` and every `.md` file for the id pattern `c-` followed by digits finds none. The only copy committed is the simulated feed frozen in `evidence/feed_snapshot_run1.zip`. With real shoppers, access to those two tables and how long they are kept would need Kloud Kart's own rules.
- The course's `docker-compose.yml` publishes PostgreSQL (5432) and the Spark UI (4040) on every network interface of the laptop. It is kept unchanged (rule above) because the stack only runs on a single laptop; the database still needs the password from `.env`, and the Spark UI is open only while a job runs. On any shared network or server, these ports would be bound to `127.0.0.1` or not published.

## Use of AI

I used AI as a thinking partner for architecture decisions, prioritisation and reviewing trade-offs, and to draft the code and documents. Every design choice was mine. I ran every command, every measurement and proof comes from my own runs, and I reviewed and approved every file before committing it.
