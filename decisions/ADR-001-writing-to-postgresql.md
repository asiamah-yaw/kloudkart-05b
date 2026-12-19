# ADR-001: Write each micro-batch to PostgreSQL in one transaction, staged by COPY and processed by one SQL function

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Yaw Omari Asiamah

## Assumptions

- **PostgreSQL stays the analytics database**, as the brief fixes.
- **One writer per run.** `tools/run_all.py start` refuses to start a second job on a run that already has one, so no two transactions write the same run's batches at once.
- **Spark replays an interrupted batch with the same batch number and the same files.** This is how Spark's file source works, and the drill 1 run showed it (`postmortem.md`). The plain engine instead re-reads every file not yet in `batch_files` (`runbook.md`, section 9).
- **A batch fits in one transaction.** The largest batch measured, a 120-file backlog of 9,501 lines, committed in one transaction (`reports/logs/job_drill.log`, `reports/reconcile_drill_run1.txt`).

## Context

PostgreSQL is the analytics database and is not changing. Nana needs numbers that match Finance exactly, and the job must survive being killed in the middle of a write (drill 1). Spark's file source replays an interrupted micro-batch with the same batch number and the same files after a restart, so the write must give the same result whether a batch arrives once or twice, and must never leave half a batch visible.

## Decision

The job writes each micro-batch inside one database transaction: its lines are copied into `staging_events` with COPY, then `process_batch` (`sql/003_process_batch.sql`) moves them into `raw_events`, `quarantine` and `scoreboard`, records the batch in `batch_log`, and the transaction commits. A batch already in `batch_log` for the same checkpoint is skipped.

## Alternatives considered

### Alternative A: Spark's JDBC writer straight into the tables

- **How it would work:** `df.write.format("jdbc").mode("append")` into `raw_events`.
- **Why it is attractive:** No driver-side code; Spark parallelises the insert.
- **Why rejected:** Append cannot skip a row whose key already exists, so a replayed batch or a re-upload fails or double-counts; and the scoreboard update would be a second, separate write.

### Alternative B: JDBC into a staging table, then a separate SQL call

- **How it would work:** JDBC append into `staging_events`, then a psycopg call to `process_batch`.
- **Why it is attractive:** Spark writes the rows; the JDBC write passed the smoke test (`reports/smoke_stream_features_run1.txt`).
- **Why rejected:** The JDBC write commits on its own, so staging and processing are two transactions; a crash between them needs a clean-up rule. COPY inside the same transaction removes that case.

### Alternative C: Spark's own stateful aggregation for the scoreboard

- **How it would work:** A grouped streaming query with a watermark, written in update mode.
- **Why it is attractive:** The standard Structured Streaming pattern.
- **Why rejected:** Covered in ADR-002: it would make the checkpoint the keeper of the counts.

## Consequences

- **What this buys:** A batch is in the tables completely or not at all. Drill 1 was rehearsed by killing the Spark container mid-batch; after a restart every check passed, 9,501 lines in = 9,288 stored + 65 duplicates + 148 set aside (`reports/reconcile_drill_run1.txt`).
- **What this costs:** Every row passes through the job's Python driver (`collect` then COPY), one batch at a time. A first version's database step compared every row of a batch with every other; indexing its temporary tables fixed that. Measured batch times are in `latency_report.md`.
- **What it costs the client if I am wrong:** If the driver became the bottleneck at high volume, freshness would slip during a burst; data would still be exact.
- **What would make me revisit this:** A load-test step where the copy or Spark time, not the database, breaks the 30-second target. That happened for Spark: at 280 events per second, files waited over 30 s while the batch SQL stayed small (median 0.10 s, at most 0.40 s per batch, against Spark's median 1.02 s and up to 5.47 s; 32 batches, `reports/logs/job_load_r280_4.log`), and the plain engine, using this same write path, held to 2,400 (`decisions/ADR-004-is-spark-justified.md`). The write path itself is unchanged: both engines share it (`jobs/kloudkart/staging.py`).

## What this survives

A kill at any point of a batch (rehearsed); a restart from the checkpoint (run `main` was stopped at 13:15:32 after batches 0 and 1 and restarted at 13:21:09 under the same stream id; its next batch was batch 2, and batches 0 and 1 were not run again, `reports/logs/job_main.log`; the totals then reconciled, `reports/reconcile_main_run2.txt`); a whole-afternoon re-upload (ADR-002); a swap of the folder for a queue, since the write path only sees a DataFrame of lines.
