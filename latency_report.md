# Landed-to-queryable latency report

Author: Yaw Omari Asiamah. Date: 2026-12-19.

## Assumptions

1. A file's modification time is the moment it landed: the generator writes each file and then closes it. What happens when a file is read before it is fully written is tested separately (`data_findings.md`, F-12).
2. The host's, the database container's and the Spark container's clocks agree within 1 second; `tools/run_all.py start` refuses to start the job otherwise.
3. The generator's normal pace (cohort_1, a file every 3 seconds) has the shape of a real day's feed. No production file was seen.
4. The laptop sets the floor, not the figure for a server: the container is pinned to 2 CPUs and 4 GiB on an Intel Core i7-10510U.

## Target

Every feed file's rows queryable in PostgreSQL within **30 seconds** of the file landing in the folder, shown on a real run (brief, constraint 4).

## Method

- **Hardware / container spec:** the Spark container pinned to **2 CPUs and 4 GiB** of memory by `docker-compose.yml`, read inside the container and printed in every report header. Both engines run in that container. PostgreSQL 16 in its own container on the same laptop (Intel Core i7-10510U, Windows 11, Docker Desktop).
- **What was timed, from which event to which event:** from the file's modification time in the landing folder (the moment the generator finished writing it, to the millisecond) to the moment the batch SQL finished, as the last step before its transaction commits (`clock_timestamp()` in `sql/003_process_batch.sql`). The commit itself follows within milliseconds, so the figure can understate by that much. Both times are stored per file in `batch_files`, and its generated column `landed_to_queryable` is their difference. The clocks must agree: `tools/run_all.py start` refuses to start the job if the database or Spark container's clock differs from the host's by more than 1 second, and records the offsets in `checkpoints/<run>/clock.log` (for these runs: +0.102 s to +0.139 s, `reports/logs/clock_live2.log`, `reports/logs/clock_liveplain.log`).
- **Runs, warm or cold, and which figure is reported:** two runs on the final code, one per engine, each the only job in the container: `live2` (Spark) and `liveplain` (plain engine, the one ADR-004 recommends). For each, the job was started first, so it was warm before the first file landed; then the generator ran for 15 minutes at its normal pace (cohort_1, a file every 3 seconds, 300 files, 23,766 data lines; `reports/logs/generator_live2_run1.log`, `reports/logs/generator_liveplain_run1.log`). The window runs from the generator's start to the last commit, so it holds every file. Median, 95th percentile and worst are given over every file.
- **How to reproduce** (for the plain engine; leave out `--engine plain` for Spark):
  1. `python tools/run_all.py start --run liveplain --engine plain`
  2. `python event_generator.py --cohort cohort_1 --out landing/liveplain --minutes 15` (in a second window)
  3. `python tools/save_report.py --name latency_liveplain --run 1 latency_report.py --run liveplain --since <start> --until <end>`

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Normal feed, plain engine (300 files, 23,766 rows) | 1 | 8.7 s | 10.9 s | 11.1 s | **Yes**, 0 of 300 files over 30 s |
| Normal feed, Spark (300 files, 23,766 rows) | 1 | 12.5 s | 19.0 s | 23.5 s | **Yes**, 0 of 300 files over 30 s |
| Spark killed mid-batch during the feed, then restarted | 1 | not measured as a distribution | | 83.1 s | **No**, by design: this was drill 1 |

Sources: `reports/latency_liveplain_run1.txt`, `reports/latency_live2_run2.txt` (run 1 of the same report ended its window at 21:57:50 and so missed the last batch, committed at 21:57:50.608: 298 of 300 files), and for the third row `reports/alert_drillw_run1.txt`, whose worst committed figure is the file that waited through the outage. Both runs reconciled: every line stored once or set aside (`reports/reconcile_liveplain_run1.txt`, `reports/reconcile_live2_run1.txt`).

**Where a file's time goes.** Every file first waits until it has been unchanged for 6 seconds (the settle rule, `data_findings.md` F-12), then for the next 5-second poll, then for its batch. The batch itself is short: plain engine, median 0.095 s (0.054 s parsing, 0.003 s copying rows into PostgreSQL, 0.021 s in the batch SQL; 181 batches, `reports/logs/job_liveplain.log`); Spark, median 1.06 s (0.57 s in Spark, 0.003 s copying, 0.023 s in the batch SQL; 168 batches, `reports/latency_live2_run2.txt`). Spark also copies each settled file into a folder of its own before it can see it.

**Normal feed rate:** 31,538 rows over the 20-minute live run, 31,538 / 1,200 s = 26.3 events per second (`reports/logs/generator_live_run1.log`); 23,766 rows over 15 minutes in the runs above, 26.4 per second.

**Under load** (same container, 3-minute steps, one report per step, each started cold): the plain engine held up to 2,400 events per second (worst 20.7 s, `reports/plain_r2400_run1.txt`) and first failed at 3,200; Spark held up to 240 (worst 22.8 s, `reports/load_r240_run4.txt`) and first failed at 280. The full tables and the verdict are in `decisions/ADR-004-is-spark-justified.md`.

## Before / after

The settle rule, added to stop half-written files losing rows, is the one change measured both ways. At normal pace on Spark, before it: median 5.0 s, worst 12.9 s (`reports/latency_live_run1.txt`, run `live`, 218 files in an 11-minute window); after it: median 12.5 s, worst 23.5 s (`reports/latency_live2_run2.txt`). In the load test at 25 events per second, Spark's median went from 4.4 s to 11.6 s (`reports/load_r25_run3.txt`, `reports/load_r25_run4.txt`). It costs about 7 seconds per file, and keeps every row (`data_findings.md` F-12). The earlier change, indexes on the batch SQL's working tables, was made before every run here except run `main`'s first two batches (111 s and 113 s, `reports/logs/job_main.log`).

## Caveats

- **One normal run per engine.** Each figure comes from one 15-minute run. Single-run worst figures vary by several seconds: the Spark load test at 160 events per second gave a worst of 29.6 s and 23.6 s in two runs with the same setup (`reports/load_r160_run1.txt`, `reports/load_r160_run2.txt`).
- **The wait has a floor.** With the 6-second settle rule and a 5-second poll, a file waits at least 6 seconds and up to about 11 before its batch starts; the plain engine's best file took 6.1 s (`reports/latency_liveplain_run1.txt`).
- **Landed means finished writing.** A file is timed from its last modification. A file written slowly is timed from when it was finished, not from when it started.
- **A laptop, not a server.** Other programs were running on the same laptop. The container limits cap what the job may use, but they do not guarantee it gets all of it.
- **A stopped job breaks the target, as it must.** Freshness depends on the job running. That is what the freshness alert is for: in the drill 1 rehearsal it emailed 38 seconds after the crash (`reports/alert_drillw_run1.txt`, `postmortem.md`).
