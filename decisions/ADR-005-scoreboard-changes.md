# ADR-005: Ship a change to the scoreboard's aggregation as SQL, rebuild its history from the stored events, and keep the job's checkpoint

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Yaw Omari Asiamah

## Assumptions

- **`raw_events` holds every event of the day once** (ADR-002), so any scoreboard's history can be rebuilt from it.
- **The change uses columns already stored.** `raw_events` keeps every column of the feed that passes the checks, including device and city. A change that needed a field not stored would need the feed read again.
- **The job may stop for the change.** Files keep landing during the stop and are counted after it; in the rehearsal the stop lasted from 16:23:19 to 16:25:34.

## Context

Drill 2: Nana asks for a change to how the scoreboard is aggregated, the exact change given on the day. The brief describes it as a change to the query's state, so the job cannot simply restart from its existing checkpoint. Whatever the change, three things must be decided: what happens to the old checkpoint, how the new scoreboard gets correct history for the day so far, and how the switch-over is proven to count nothing twice and skip nothing.

## Decision

The scoreboards are PostgreSQL tables, filled in the same transaction as the events (ADR-001, ADR-002), so the Spark job holds no aggregation state and its checkpoint only records which files were read. A change to the aggregation is shipped as a new numbered SQL file: the new table; a view `<table>_expected` that computes the same counts straight from `raw_events`; a trigger on `raw_events` that adds exactly the rows each insert stored; and a rebuild of the table from that view. `tools/run_all.py start` applies every SQL file before the job starts, so the rebuild runs while no batch can. The old checkpoint is kept, and the old scoreboard keeps working.

## Alternatives considered

### Alternative A: Spark's own stateful aggregation, with a new checkpoint

- **How it would work:** The scoreboard is a grouped streaming query with a watermark. For the change, stop the job, start the new query with an empty checkpoint, and backfill the day so far by a separate batch job over the stored events.
- **Why it is attractive:** The standard Structured Streaming pattern; the aggregation runs where the data is read.
- **Why rejected:** A new checkpoint makes the file source re-read every file in the folder, and the backfill and the live query must agree on where one stops and the other starts. That boundary is exactly where a count is skipped or doubled. It also puts the counts in the checkpoint, so a lost checkpoint loses them (ADR-002, alternative C).

### Alternative B: the scoreboard as a view only, computed when read

- **How it would work:** No scoreboard table; the analyst's query groups `raw_events` every time it runs.
- **Why it is attractive:** Nothing to rebuild and nothing to switch over: a change is a new view.
- **Why rejected:** Every read scans all of the day's events, and the scoreboard is read every minute during a promotion. A view is kept, as `<table>_expected`, but only as the proof the table is checked against.

## Consequences

- **What this buys:** A change to the aggregation touches no Spark code and no checkpoint. History is rebuilt from the same events that are already counted once, and the proof is mechanical: the table equals the view, row by row, both ways. Rehearsed on run `drill2` with a 5-minute scoreboard (`sql/004_scoreboard_5min.sql`) while the generator was feeding:
  1. The job ran from 16:18:50 and committed 40 batches (5,608 events stored); a stop was requested at 16:22:59 and the job stopped at 16:23:19 (`reports/logs/job_drill2.log`).
  2. With the job stopped and files still landing, `sql/004_scoreboard_5min.sql` was written (16:23:48, the file's modification time on the laptop; no report records it); the next start, at 16:25:34, applied it and rebuilt the 5-minute history from `raw_events` before the job resumed.
  3. The job then committed 17 more batches (6,713 events), the first one holding every file that had waited during the stop (`reports/logs/job_drill2.log`).
  4. The 5-minute scoreboard equals its view: 69 rows in the table, 69 expected, 0 differences either way (`reports/check_board_drill2_run1.txt`). The full reconciliation passed: 12,607 lines = 12,321 stored + 90 duplicates + 196 set aside, and 12,321 = 5,608 + 6,713 (`reports/reconcile_drill2_run1.txt`).
- **What this costs:** The job stops for the change; the files that land meanwhile wait and are counted on restart (in the rehearsal, the stop lasted from 16:23:19 to 16:25:34). Each scoreboard adds one trigger to every insert.
- **What it costs the client if I am wrong:** If a rebuilt table and its view disagreed, the check fails loudly and the old scoreboard is still there; nothing is lost, the new one is not trusted until the check passes.
- **What would make me revisit this:** A change that needs something `raw_events` does not store (for example a column the feed never sent), or a scoreboard read so often that its triggers slow the batches; the batch timings in `job.log` would show it.

## What this survives

A change of window, of grouping or of measure, as long as `raw_events` holds the input; files landing during the change (they wait and are counted once); a restart in the middle of the change (the SQL file runs again at the next start and rebuilds from the same events); and a lost checkpoint (ADR-002: every file is re-read and every key is skipped).
