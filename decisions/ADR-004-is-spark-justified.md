# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Yaw Omari Asiamah

## Assumptions

- **Same container limits for both engines.** Both ran in the same container, pinned to 2 CPUs and 4 GiB of memory, each as the only job in it.
- **Each step started cold.** Every load-test step had its own landing folder, database schema and a newly started job; no step benefited from a warm job or cache left by the one before.
- **A laptop, not a server.** All figures were measured on a laptop (Intel Core i7-10510U) also running the PostgreSQL container; a server's ceilings would differ.
- **The flip point is an estimate.** The 1,800 events per second below is three quarters of the plain engine's last passing step (2,400), not a measured limit.

## Context

Nana asked, fairly, whether Kloud Kart has "big data" and whether Spark is worth paying for. This ADR answers from measurements, not reputation. Both engines below were measured in the same container, pinned to 2 CPUs and 4 GiB of memory, on a laptop with an Intel Core i7-10510U, with the PostgreSQL container beside it, on the same final code (the settle rule for half-written files included, `data_findings.md` F-12).

**What the normal feed delivers.** The live run wrote 31,538 rows in 20 minutes: 31,538 / 1,200 s = **26.3 events per second** (`reports/logs/generator_live_run1.log`). Tripling gives about 79 events per second (26.3 × 3). A flash sale doubles traffic on top of that, about 158 events per second (79 × 2).

**The two engines.** Both read the same folder, parse with the same rules and write each batch through the same code and SQL in one transaction (`jobs/kloudkart/staging.py`, `sql/003_process_batch.sql`), so duplicate safety, quarantine and the scoreboard are identical.

- **Spark** (`jobs/stream_events.py`): Structured Streaming with a 5-second trigger; Spark's checkpoint records which files belong to each batch.
- **Plain** (`jobs/poll_events.py`): one Python process that lists the folder every 5 seconds; the record of which files are done is `batch_files`, written in the same transaction as the rows.

Both are proven to store the same thing: the drill feed through each gives the same rows as the original `drill` run in every table (`reports/compare_drill_settledrill2_run1.txt`, `reports/compare_drill_plaindrill3_run1.txt`). Both survive being killed in the middle of a batch: Spark in the drill 1 re-run (`reports/reconcile_drillw_run1.txt`), plain in its own kill test (`reports/reconcile_plainkill_run1.txt`, `reports/compare_drill_plainkill_run1.txt`). Both keep every row of a half-written file (`reports/reconcile_halfws2_run1.txt`, `reports/reconcile_halfwp2_run1.txt`).

**Load test.** One command per step: `python tools/load_test.py --rate <N> --minutes 3 --run-number <n> --engine <spark|plain>`. Every step starts cold, with its own landing folder, database schema and a newly started job, and is the only job in the container. The rate achieved is the generator's own figure; it reached every rate asked. Each engine was driven upward until the first step where a file waited more than 30 seconds.

| Rate asked = achieved (events/s) | Spark median / p95 / worst (s) | Spark files over 30 s | Plain median / p95 / worst (s) | Plain files over 30 s |
|---|---|---|---|---|
| 25 | 11.6 / 15.0 / 16.3 | 0 of 57 | 8.4 / 11.0 / 11.1 | 0 of 57 |
| 50 | 11.1 / 13.6 / 17.7 | 0 of 114 | 8.6 / 10.8 / 11.1 | 0 of 114 |
| 80 | 11.9 / 14.5 / 17.5 | 0 of 186 | 8.6 / 10.8 / 11.0 | 0 of 186 |
| 160 | 12.1 / 20.4 / 25.7 | 0 of 365 | 8.8 / 11.1 / 12.6 | 0 of 365 |
| 200 | 13.6 / 17.8 / 20.3 | 0 of 455 | 8.9 / 11.1 / 11.4 | 0 of 455 |
| 240 | 13.8 / 17.4 / 22.8 | 0 of 539 | 8.9 / 11.2 / 12.0 | 0 of 539 |
| 280 | 14.5 / 27.0 / **32.8** | **12 of 633** | 9.0 / 11.4 / 12.0 | 0 of 633 |
| 320 to 1,600 (9 steps) | not run: Spark broke at 280 | | worst between 11.9 and 15.6 | 0 at every step |
| 2,400 | | | 14.1 / 18.6 / 20.7 | 0 of 5,340 |
| 3,200 | | | 52.8 / 122.5 / **128.0** | **4,477 of 7,124** |

Reports: Spark `reports/load_r<rate>_run4.txt`; plain `reports/plain_r<rate>_run1.txt`, one per rate (320, 400, 480, 560, 640, 800, 960, 1,280 and 1,600 included).

**Spark held up to 240 events per second and first broke at 280. The plain engine held up to 2,400 and first broke at 3,200.** At every rate both ran, the plain engine's worst file was below Spark's p95, and its median was 2.5 to 5.5 seconds lower.

**Where Spark's time goes.** At today's volume a Spark batch spends most of its time in Spark itself: in the final-code live run the median batch took 1.06 s, of which 0.57 s in Spark, 0.003 s copying rows into PostgreSQL and 0.023 s in the batch SQL (`reports/latency_live2_run2.txt`). The plain engine's median batch in the same feed took 0.095 s, of which 0.054 s parsing (`reports/logs/job_liveplain.log`, `latency_report.md`). On the same 120-file backlog of the drill feed, one batch on the final code took Spark 14.0 s (`reports/logs/job_settledrill2.log`) and the plain engine 2.79 s, of which 2.18 s parsing (`reports/logs/job_plaindrill3.log`). For the settle rule, Spark also needs a copy of each file in a folder of its own, because it cannot be told to wait for a file; the plain engine just waits.

**Earlier figures, superseded.** The first Spark load test (`reports/load_r<rate>_run1.txt`, `load_r160_run2.txt`) broke at 240, but a second, idle job shared the container through every step and the code predated the final version; the clean re-run on the code before the settle rule held to 560 and broke at 640 (`reports/load_r<rate>_run2.txt`, `_run3.txt`, `load_r400_run1.txt` to `load_r640_run1.txt`). The settle rule costs Spark about 7 seconds per file (median at 25 events per second: 4.4 s in `reports/load_r25_run3.txt`, 11.6 s in `reports/load_r25_run4.txt`) and lowers its ceiling to 240. Only the final-code figures above are used for the verdict.

## Decision

**Spark is not justified at this volume. The plain engine runs the trial and the fashion sale; the Spark job stays in the repository as the brief's required pipeline and as a fallback.**

Kloud Kart does not have big data. At 26.3 events per second, and at 158 with tripling plus a flash sale, one ordinary Python process on 2 CPUs keeps every file well inside 30 seconds: its worst file at 160 events per second was 12.6 s, against Spark's 25.7 s. Both engines store exactly the same rows. The plain engine is faster at every rate, holds ten times the load on the same container (2,400 against 240 events per second) and needs no Java runtime.

## Alternatives considered

### Alternative A: Spark Structured Streaming (the built pipeline)

- **How it would work:** as built: Spark lists the folder every 5 seconds, its checkpoint records each batch's files, and each batch is written in one transaction.
- **Why it is attractive:** file discovery and a checkpoint that replays exactly the batch it lost (`reports/reconcile_drillw_run1.txt`); the same job reads a Kafka topic with a small change; and it can spread one job over more CPUs or machines without a rewrite.
- **Why rejected:** none of that is needed at this volume, and on the same 2 CPUs it is the slower engine: it breaks at 280 events per second, where the plain engine has not slowed. Its 4 GiB Java container and the extra copy step for half-written files are cost without benefit here.

### Alternative B: a script that polls the folder every minute

- **How it would work:** a scheduled script wakes every 60 seconds, reads any new files and loads them.
- **Why it is attractive:** the simplest design anyone on the team could maintain, and what a developer proposed.
- **Why rejected:** it fails the brief's own target at any volume. A file that lands just after a poll waits up to 60 seconds before it is even read, against a 30-second bar. The plain engine is this idea with a 5-second poll.

### Alternative C: a message queue (Kafka) instead of the folder

- **How it would work:** the web team publishes each event to a topic, and the job reads the topic instead of the folder.
- **Why it is attractive:** a queue holds events in order, and it is the usual path for much larger volumes.
- **Why rejected:** not needed at this volume. The folder meets every target, and a queue adds a broker to run and watch. If the web team moves to a queue, that is a separate decision, and it is the one place where the Spark job, which already reads Kafka, would save work. Tested later at normal pace, not under load: the Spark job reads the topic with one new option and the same guarantees (`decisions/ADR-007-queue-swap.md`).

## Consequences

- **What this buys:** a pipeline any Python developer can read, faster at every measured rate, with a measured ceiling of 2,400 events per second on 2 CPUs and 4 GiB, about 91 times today's rate (2,400 / 26.3) and 15 times tripling plus a flash sale (2,400 / 158). The same proofs as Spark: identical rows, safe under a kill, no lost half-written file.
- **What this costs:** two engines in the repository instead of one, with one shared write path so they cannot drift on what they store; the plain engine has no Spark checkpoint, so `status` reports progress from the database instead (`runbook.md`); and a move to a queue would need a consumer written for the plain engine.
- **What it costs the client if I am wrong:** if the feed grows past one machine, the job must move back to Spark or to a larger machine. Both engines write the same tables through the same SQL, so switching is a restart on a new run, not a rebuild, and the Spark job is already proven.
- **What would make me revisit this:** the volume at which the answer flips. **Sustained traffic past about 1,800 events per second** (three quarters of the plain engine's last passing rate, 2,400) is the point to plan; past 2,400 one 2-CPU machine of this size is no longer enough, and Spark's ability to spread the work over more CPUs or machines starts to earn its cost. A move to a queue would also reopen it.

## What this survives

- **Tripling:** yes. 80 events per second, worst file 11.0 s (`reports/plain_r80_run1.txt`).
- **Tripling plus a flash sale:** yes, with wide margin. 160 events per second, worst file 12.6 s (`reports/plain_r160_run1.txt`).
- **A kill in the middle of a batch:** yes, nothing lost or counted twice (`reports/reconcile_plainkill_run1.txt`).
- **A swap to a queue:** not without new code for the plain engine (a Kafka consumer); the Spark job already reads the topic (`decisions/ADR-007-queue-swap.md`).
- **What it does not survive:** a sustained 3,200 events per second or more on 2 CPUs and 4 GiB (`reports/plain_r3200_run1.txt`). The fix there is a bigger machine or Spark across several.
