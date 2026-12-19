# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Yaw Omari Asiamah

## Context

Nana asked, fairly, whether Kloud Kart has "big data" and whether Spark is worth paying for. This ADR answers from measurements, not reputation. Every timing below was measured with the Spark container pinned to 2 CPUs and 4 GiB of memory, on a laptop with an Intel Core i7-10510U, running the PostgreSQL container beside it.

**What the normal feed delivers.** The live run wrote 31,538 rows in 20 minutes: 31,538 / 1,200 s = **26.3 events per second** (`reports/logs/generator_live_run1.log`). Tripling gives about 79 events per second (26.3 × 3). A flash sale doubles traffic on top of that, about 158 events per second (79 × 2).

**Load test.** One command per step, `python tools/load_test.py --rate <N> --minutes 3 --run-number <n>`. Each step gets its own landing folder, checkpoint and database schema. The rate achieved is the generator's own figure.

| Rate asked (events/s) | Rate achieved | Median (s) | p95 (s) | Worst (s) | Files over 30 s | Report |
|---|---|---|---|---|---|---|
| 25 | 25 | 7.0 | 18.0 | 21.8 | 0 of 57 | `reports/load_r25_run1.txt` |
| 50 | 50 | 6.9 | 17.3 | 23.5 | 0 of 114 | `reports/load_r50_run1.txt` |
| 80 | 80 | 7.9 | 21.3 | 27.8 | 0 of 186 | `reports/load_r80_run1.txt` |
| 160 | 160 | 10.8 | 21.9 | 29.6 | 0 of 365 | `reports/load_r160_run1.txt` |
| 160 (repeat) | 160 | 9.9 | 16.3 | 23.6 | 0 of 365 | `reports/load_r160_run2.txt` |
| 200 | 200 | 12.6 | 23.5 | 29.4 | 0 of 455 | `reports/load_r200_run1.txt` |
| 240 | 240 | 13.6 | 25.2 | 32.9 | 9 of 539 | `reports/load_r240_run1.txt` |
| 280 | 280 | 16.6 | 25.8 | 33.5 | 13 of 633 | `reports/load_r280_run1.txt` |
| 320 | 320 | 31.7 | 68.9 | 77.6 | 389 of 725 | `reports/load_r320_run1.txt` |

Freshness held up to 200 events per second and first broke at 240. The generator hit every rate asked, so the limit found is the pipeline's, not the generator's. Tripling plus a flash sale (158) sits at 79% of the last rate that held (158 / 200). The two runs at 160 differ by 6 s in the worst case (29.6 against 23.6), so a single run near the edge is not proof of margin.

**Where the time goes.** In the normal live run the median batch took 1.05 s: 0.60 s in Spark, 0.003 s copying rows into PostgreSQL and 0.020 s in the batch SQL (`reports/latency_live_run1.txt`). The work that makes the numbers trustworthy (duplicate keys, quarantine, scoreboard) is the 0.020 s, and it lives in PostgreSQL, not in Spark.

## Decision

**Spark is not justified by volume. We keep it for this trial, because it is built, proven and costs nothing extra in money, and we record the volume at which the answer would change.**

Kloud Kart does not have big data. At 26.3 events per second, one ordinary process could do this job. But the pipeline already meets every target on a small, fixed machine, and replacing a proven system five weeks before the fashion sale is a bigger risk than keeping it.

## Alternatives considered

### Alternative A: a script that polls the folder every minute

- **How it would work:** a scheduled script wakes every 60 seconds, reads any new files and loads them.
- **Why it is attractive:** it is the simplest design anyone on the team could maintain, and it is what a developer proposed.
- **Why rejected:** it fails the brief's own target at any volume. A file that lands just after a poll waits up to 60 seconds before it is even read, against a 30-second bar.

### Alternative B: a plain script that polls every few seconds and reuses the same SQL

- **How it would work:** one Python process lists the folder every 5 seconds, parses new files, copies them into the same staging table and calls the same `process_batch` function in one transaction. Duplicate safety and the scoreboard would be unchanged, because they live in PostgreSQL.
- **Why it is attractive:** at today's 26.3 events per second it handles about 130 rows per 5 seconds, and at tripling plus a flash sale (about 158 per second) about 790. **Estimate, not measured:** the database steps take about 0.02 s per batch at today's size (`reports/latency_live_run1.txt`), so one process would very likely keep up at both volumes, with no Java runtime and no 4 GiB container. This is the fair rival, and for a new build at this volume it would be the simpler choice.
- **Why rejected:** not because it would be too slow, but because it would be new code five weeks before the sale. It would need its own record of which files were processed, kept in the same transaction as the rows; a safe restart after being killed mid-batch; and its own handling of half-written files. Spark already does all three, and they are proven (`reports/reconcile_drill_run1.txt`, `reports/reconcile_main_run2.txt`). We did not build or load-test this script; that would have taken about two hours.

### Alternative C: a message queue (Kafka) instead of the folder

- **How it would work:** the web team publishes each event to a topic, and the job reads the topic instead of the folder.
- **Why it is attractive:** a queue holds events in order, and it is the usual path for much larger volumes.
- **Why rejected:** not needed at this volume. The folder meets every target, and a queue adds a broker to run and watch. Whether to swap is a separate decision, not made here.

## Consequences

- **What this buys:** file discovery and a checkpoint that remembers which files belong to each batch, so a killed job replays exactly the batch it lost (`reports/reconcile_drill_run1.txt`). The same job can read a Kafka topic with a small change, which matters to Nana's fear of rework. And a measured ceiling: 200 events per second on 2 CPUs and 4 GiB, about 7.6 times today's rate (200 / 26.3).
- **What this costs:** a 4 GiB container and a Java runtime for a job a small script could do; about 0.6 s of Spark work per batch (`reports/latency_live_run1.txt`); and a tool a future maintainer must know. It costs no licence or cloud money.
- **What it costs the client if I am wrong:** keeping Spark costs some memory and some complexity, not money or correctness. Replacing it now would cost a rebuild and a re-run of every proof before the sale.
- **What would make me revisit this:** the volume at which the answer flips. Below 200 events per second on this machine size, the choice is about maintenance, and a plain script would be the simpler choice for a new build. Above it, one machine of this size stops being enough. Spark then earns its place, because it spreads the same job over more CPUs or machines without a rewrite. The plain script's own ceiling is not measured. A sustained feed past about 150 events per second (three quarters of the last rate that held) is the point to plan more CPUs.

## What this survives

- **Tripling:** yes. 79 events per second passed with no late file (`reports/load_r80_run1.txt`).
- **Tripling plus a flash sale:** yes, twice, with no late file, but with less margin (`reports/load_r160_run1.txt`, `reports/load_r160_run2.txt`).
- **A swap to a queue:** yes in principle, because Spark reads a Kafka topic with the same job; not yet shown in this repository.
- **What it does not survive:** a sustained rate of 240 events per second or more on 2 CPUs and 4 GiB (`reports/load_r240_run1.txt`). The fix there is more CPUs, not new code.
