# Runbook — Kloud Kart live shopper pipeline

Author: Yaw Omari Asiamah
Date: 2026-12-19

For the teammate on call. You do not need to know the code. Every command runs in PowerShell from the repository folder (`C:\Users\YawAsiamah\kloudkart-05b`), with Docker Desktop running. Every tool ends its output with `DONE`, or `STOPPED:` and the reason.

## 1. What is running

- The **web team's feed** drops a CSV file into `landing\<run>\` every few seconds (`<run>` is the run's name; the live one is `main`).
- The **streaming job** runs inside the `spark` container. Every 5 seconds it takes the new files, cleans them and writes them to the PostgreSQL schema `kk_<run>`, one batch at a time. Each batch is one database transaction: it is either fully in or not at all.
- **Nana's tables** in `kk_<run>`: `raw_events` (every shopper event once), `scoreboard` (views, cart adds, purchases and purchase value per minute and category), `quarantine` (rows set aside, each with a reason).
- **The job's memory** of which files it has done is its checkpoint folder, `checkpoints\<run>\spark\`. Its log is `checkpoints\<run>\job.log` (one line per batch) and `checkpoints\<run>\job.err` (Spark's own messages).

## 2. Start, stop and check

| To | Run | You should see |
|---|---|---|
| Start the stack (once after a reboot) | `docker compose up -d` | `db` Healthy, `spark` Running |
| Start the job | `python tools\run_all.py start --run main` | two `clock:` lines under 1 s, one `applied sql/<file>` line per SQL file, `job started`, `DONE` |
| Start the freshness alert (after starting the job) | `docker compose --profile alerts up -d`, then, in a second window that you leave open, `python tools\freshness_watch.py --run main` | one line per check every 15 s; alerts arrive at http://localhost:8025 |
| Check the job | `python tools\run_all.py status --run main` | `state: HEALTHY`, `DONE` |
| Stop the job cleanly | `python tools\run_all.py stop --run main` | `job for run main stopped after its current batch`, `DONE` |
| Prove the numbers | `python tools\save_report.py --name reconcile_main --run <next number> reconcile.py --run main` | `ALL PASSED` in `reports\reconcile_main_run<N>.txt` |

`start` refuses, with the reason, if the stack is down, the folder is missing, a job for the same run is already running (one writer at a time), or a container clock is more than 1 second off the PC's clock. Starting twice is safe: the second start refuses.

For `--run <next number>`, look in `reports\` for the highest `reconcile_main_run<N>.txt` and use N + 1. The tool refuses to overwrite an earlier report.

## 3. Healthy or stuck

Read `status`:

| `status` says | Meaning | First action |
|---|---|---|
| `state: HEALTHY` | The job is running and no landed file has waited more than 60 s | Nothing |
| `state: STUCK` | The job is running but a landed file has waited more than 60 s | Section 4 |
| `state: STOPPED (no job process)` | The job is not running | Section 5 (drill 1) |
| `STOPPED:` followed by a reason | Docker or the database is not answering, or a check failed | `docker compose up -d`, then `status` again |

Two other lines help: `worst landed-to-queryable` (the slowest file in the last 5 minutes, target 30 s) and `checkpoint: last batch planned N, last batch finished M`. Planned and finished differ only while a batch is running, or after the job died during one.

## 4. The freshness alert, or `STUCK`

The freshness target is 30 seconds from a file landing to its rows being queryable.

1. Run `status`. If the state is `STOPPED`, go to section 5.
2. Look at the last lines of `checkpoints\main\job.log`. A `"batch"` line shows the batch's `seconds`; a batch that takes longer than 30 s means the job is slower than the feed (for example during a flash sale).
3. Look at the end of `checkpoints\main\job.err` for a line with `ERROR`.
4. If batches are simply slow, the job catches up on its own once the burst passes; watch `waiting` fall in `status`. Do not restart it: a restart adds a minute of start-up.
5. If no new `"batch"` line has appeared for more than a minute while files are waiting, stop and start the job (section 2). Nothing is lost: see section 5.

## 5. Drill 1: the job died mid-batch

What happened: the job was killed while writing a batch. That batch's transaction never committed, so none of its rows are in the tables. Spark recorded the batch as planned (in `checkpoints\main\spark\offsets\`) but not as finished (`checkpoints\main\spark\commits\`), so on restart it runs exactly the same files again as the same batch.

1. `python tools\run_all.py status --run main`. If it prints `STOPPED:` with a reason instead of a state (for example after the Spark container itself was killed), run `docker compose up -d` and run `status` again. Expect `state: STOPPED`, and `checkpoint: last batch planned N, last batch finished N-1 (one batch in flight or interrupted)`. Note N, and the `last batch in the database` number.
2. Write down what was in flight: the batch number N and whether it is in the database. If `last batch in the database` is N, the database committed it just before the job died, and the restart will skip it (it is already logged). If it is N-1, the batch rolled back and the restart will process it again.
3. Do **not** touch `checkpoints\main\`. Do **not** delete anything.
4. `python tools\run_all.py start --run main`. Wait for `DONE`.
5. After a minute, `status` again. Expect `HEALTHY`, `waiting: 0` once the feed has caught up, and planned equal to finished.
6. Prove it: run the reconciliation (section 2) with the next run number. Every check must say PASS. Compare its TOTALS with the last report before the drill: views, cart adds and purchases can only have grown by the files that landed since, and `no event stored twice` must pass.
7. Keep the reports and the lines of `job.log` around the drill for the post-mortem.

## 6. Drill 2: a change to how the scoreboard is aggregated

The scoreboard is built in the database from `raw_events`, not held inside Spark. So a change to how it is aggregated does not touch the job's checkpoint: the checkpoint only remembers which files were read. The change is shipped in SQL, and the scoreboard's history for the day is rebuilt from `raw_events`, which already holds every event once.

1. Write the change down exactly as given (for example "per 5 minutes instead of per minute", or "add the device").
2. Stop the job cleanly: `python tools\run_all.py stop --run main`. While it is stopped, files keep landing and simply wait.
3. Copy `sql\004_scoreboard_5min.sql` to a new file with the next number (the next free number, for example `sql\006_scoreboard_change.sql`; `004` and `005` are taken) and change it to the new aggregation. Keep its shape, all in one transaction: the new table; a view `<table>_expected` that computes the same columns straight from `raw_events`; a trigger on `raw_events` that adds exactly the rows each insert stored; and a rebuild of the table from the view. Do not edit `sql\003_process_batch.sql`, and do not drop the old `scoreboard` table: it keeps working until the new one is proven.
4. Start the job: `python tools\run_all.py start --run main`. `start` applies every `sql\NNN_*.sql` file in number order before the job starts, so the history is rebuilt while no batch can run, and the files that waited during the stop are then counted through the new trigger.
5. Prove the switch-over once the waiting files are processed (`status` shows `waiting 0`): `python tools\save_report.py --name check_board_main --run <next number> check_board.py --run main --table <new table>`, and a normal reconciliation (section 2). Both must say `ALL PASSED`. `check_board` compares the new table with its view row by row, both ways: 0 differences means nothing was counted twice and nothing was skipped, including the batches before the change, the files that waited, and the batches after it.
6. The old checkpoint is kept: the change did not touch what it remembers.

## 7. When the checkpoint may be deleted, and when not

- **Never** while the job is running.
- **Never** to "fix" a stopped or stuck job: a restart from the checkpoint is always the first step (sections 4 and 5).
- **Only** if Spark refuses to start from it (`job.err` then says the checkpoint is incompatible), and only after a clean stop. Then move `checkpoints\main\` aside instead of deleting it (for example rename it to `checkpoints\main_old_<date>`), and start again. The job gets a new stream id and re-reads every file in `landing\main\`. Nothing is counted twice, because every event already stored has the same key and is skipped; the cost is time to re-read the folder.
- **Never** drop the database schema `kk_<run>`: it is Nana's data and the only record of what has been counted.

## 8. Where things are

| What | Where |
|---|---|
| Job log, one line per batch | `checkpoints\<run>\job.log` |
| Spark messages and errors | `checkpoints\<run>\job.err` |
| Checkpoint (which files are done) | `checkpoints\<run>\spark\` |
| Proof reports | `reports\reconcile_<run>_run<N>.txt` |
| Tables | PostgreSQL, schema `kk_<run>` |
| Reasons a row is set aside | table `reason_codes` in the schema |
