# Runbook — Kloud Kart live shopper pipeline

Author: Yaw Omari Asiamah. Date: 2026-12-19.

For the teammate on call. You do not need to know the code. Every command runs in PowerShell from the repository folder (the folder holding `README.md`), with Docker Desktop running. Every tool ends its output with `DONE`, or `STOPPED:` and the reason.

Sections 2 to 8 are written for the Spark job, the one the drills run. The plain-Python engine, recommended for the trial in `decisions\ADR-004-is-spark-justified.md`, has its own section: 9.

## 1. What is running

- The **web team's feed** drops a CSV file into `landing\<run>\` every few seconds (`<run>` is the run's name; the live one is `sale`, in folder `landing\sale\`; create the folder before the first start).
- The **streaming job** runs inside the `spark` container. By default it is the Spark job (`jobs\stream_events.py`); the plain-Python engine (`--engine plain`, section 9) behaves the same way towards the tables. Every 5 seconds it takes the new files that have stopped changing, cleans them and writes them to the PostgreSQL schema `kk_<run>`, one batch at a time. Each batch is one database transaction: it is either fully in or not at all.
- **Nana's tables** in `kk_<run>`: `raw_events` (every shopper event once), `scoreboard` (views, cart adds, purchases and purchase value per minute and category), `quarantine` (rows set aside, each with a reason).
- **The job's memory** of which files it has done is Spark's checkpoint folder `checkpoints\<run>\spark\`, and the table `batch_files`, written in the same transaction as the rows. Its log is `checkpoints\<run>\job.log` (one line per batch) and `checkpoints\<run>\job.err` (error messages).

## 2. Start, stop and check

| To | Run | You should see |
|---|---|---|
| Start the stack (once after a reboot) | `docker compose up -d` | `db` Healthy, `spark` Running |
| Start the job | `python tools\run_all.py start --run sale` | two `clock:` lines under 1 s, one `applied sql/<file>` line per SQL file, `job started`, `DONE` |
| Start the freshness alert (after starting the job) | `docker compose --profile alerts up -d`, then, in a second window that you leave open, `python tools\freshness_watch.py --run sale` | one line per check every 15 s; alerts arrive at http://localhost:8025 |
| Check the job | `python tools\run_all.py status --run sale` | `state: HEALTHY`, `DONE` |
| Stop the job cleanly | `python tools\run_all.py stop --run sale` | `job for run sale stopped after its current batch`, `DONE` |
| Prove the numbers | `python tools\save_report.py --name reconcile_sale --run <next number> reconcile.py --run sale` | `ALL PASSED` in `reports\reconcile_sale_run<N>.txt` |

For the plain engine, see section 9.

`start` refuses, with the reason, if the stack is down, the folder is missing, a job for the same run is already running (one writer at a time), or a container clock is more than 1 second off the PC's clock. Starting twice is safe: the second start refuses.

**Half-written files.** The job reads a file only once it has been unchanged for 6 seconds, so a file still being copied in is never read half-way (`data_findings.md`, F-12). The Spark job does this for runs started on the current code (the first line of `job.log` for each start says `"settle_rule": true`); the test run `main` was started before the rule and keeps reading its folder directly, because Spark cannot move an existing checkpoint to another folder. The plain engine always does it.

For `--run <next number>`, look in `reports\` for the highest `reconcile_sale_run<N>.txt` and use N + 1. The tool refuses to overwrite an earlier report.

## 3. Healthy or stuck

Read `status`:

| `status` says | Meaning | First action |
|---|---|---|
| `state: HEALTHY` | The job is running and no landed file has waited more than 30 s, the same bar as the alert | Nothing |
| `state: STUCK` | The job is running but a landed file has waited more than 30 s | Section 4 |
| `state: STOPPED (no job process)` | The job is not running | Section 5 (drill 1) |
| `STOPPED:` followed by a reason | Docker or the database is not answering, or a check failed | `docker compose up -d`, then `status` again |

Two other lines help: `worst landed-to-queryable` (the slowest file in the last 5 minutes, target 30 s) and `checkpoint:`. For the Spark job it says `last batch planned N, last batch finished M`; planned and finished differ only while a batch is running, or after the job died during one. (Plain engine: section 9.)

`status` also says whether a freshness watcher has checked the run in the last 60 s. If it prints `freshness watcher: WARNING`, start the watcher (section 2): without it, nobody is emailed when the data goes stale. Every `status` is written to `checkpoints\sale\status.log` with its time, so the post-mortem can read when the problem was first seen.

## 4. The freshness alert, or `STUCK`

The freshness target is 30 seconds from a file landing to its rows being queryable.

1. Run `status`. If the state is `STOPPED`, go to section 5.
2. Look at the last lines of `checkpoints\sale\job.log`. A `"batch"` line shows the batch's `seconds`; a batch that takes longer than 30 s means the job is slower than the feed (for example during a flash sale).
3. Look at the end of `checkpoints\sale\job.err` for an error message.
4. If batches are simply slow, the job catches up on its own once the burst passes; watch `waiting` fall in `status`. Do not restart it: a restart adds start-up time (measured from `start` to the job's `started` line: 10 s for Spark, 3 s for the plain engine, `reports\logs\clock_live2.log` with `job_live2.log`, and `clock_liveplain.log` with `job_liveplain.log`).
5. If no new `"batch"` line has appeared for more than a minute while files are waiting, stop and start the job (section 2). Nothing is lost: see section 5.

## 5. Drill 1: the job died mid-batch

What happened: the job was killed while writing a batch. That batch's transaction never committed, so none of its rows are in the tables, and none of its files are in `batch_files`. Spark recorded the batch as planned in `checkpoints\sale\spark\offsets\` but not as finished in `checkpoints\sale\spark\commits\`, and on restart runs exactly the same files again as the same batch. (Plain engine: section 9.)

1. `python tools\run_all.py status --run sale`. If it prints `STOPPED:` with a reason instead of a state (for example after the Spark container itself was killed), run `docker compose up -d` and run `status` again. Expect `state: STOPPED` and `checkpoint: last batch planned N, last batch finished N-1 (one batch in flight or interrupted)`; if it died in its very first batch, finished says `None`. Note N, and the `last batch in the database` number.
2. Write down what was in flight: the batch number N and whether it is in the database. If `last batch in the database` is N, the database committed it just before the job died, and the restart will skip it (it is already logged). If it is N-1 or `none yet`, the batch rolled back and the restart will process it again.
3. Do **not** touch `checkpoints\sale\`. Do **not** delete anything.
4. `python tools\run_all.py start --run sale`. Wait for `DONE`.
5. After a minute, `status` again. Expect `HEALTHY`, planned equal to finished, and `waiting: 0` once the feed has caught up.
6. Prove it: run the reconciliation (section 2) with the next run number. Every check must say PASS. Compare its TOTALS with the last report before the drill: views, cart adds and purchases can only have grown by the files that landed since, and `no event stored twice` must pass.
7. Keep the reports and the lines of `job.log` around the drill for the post-mortem.

## 6. Drill 2: a change to how the scoreboard is aggregated

The scoreboard is built in the database from `raw_events`, not held inside the job. So a change to how it is aggregated does not touch Spark's checkpoint or the job's memory of which files were read (`decisions\ADR-005-scoreboard-changes.md`). The change is shipped in SQL, and the scoreboard's history for the day is rebuilt from `raw_events`, which already holds every event once.

1. Write the change down exactly as given (for example "per 5 minutes instead of per minute", or "add the device").
2. Stop the job cleanly: `python tools\run_all.py stop --run sale`. While it is stopped, files keep landing and simply wait.
3. Copy `sql\004_scoreboard_5min.sql` to a new file with the next number (the next free number, for example `sql\007_scoreboard_change.sql`; `004`, `005` and `006` are taken) and change it to the new aggregation. Keep its shape, all in one transaction: the new table; a view `<table>_expected` that computes the same columns straight from `raw_events`; a trigger on `raw_events` that adds exactly the rows each insert stored; and a rebuild of the table from the view. Do not edit `sql\003_process_batch.sql`, and do not drop the old `scoreboard` table: it keeps working until the new one is proven.
4. Start the job: `python tools\run_all.py start --run sale` (plain engine: add `--engine plain`, section 9). `start` applies every `sql\NNN_*.sql` file in number order before the job starts, so the history is rebuilt while no batch can run, and the files that waited during the stop are then counted through the new trigger.
5. Prove the switch-over once the waiting files are processed (`status` shows `waiting 0`): `python tools\save_report.py --name check_board_sale --run <next number> check_board.py --run sale --table <new table>`, and a normal reconciliation (section 2). Both must say `ALL PASSED`. `check_board` compares the new table with its view row by row, both ways: 0 differences means nothing was counted twice and nothing was skipped, including the batches before the change, the files that waited, and the batches after it.
6. Nothing the job remembers is touched: the Spark checkpoint and `batch_files` still list exactly the files read.

## 7. When the checkpoint may be deleted, and when not

This section is for the Spark job. The plain engine has no checkpoint folder (section 9).

- **Never** while the job is running.
- **Never** to "fix" a stopped or stuck job: a restart from the checkpoint is always the first step (sections 4 and 5).
- **Only** if Spark refuses to start from it (`job.err` then says the checkpoint is incompatible), and only after a clean stop. Then move `checkpoints\sale\` aside instead of deleting it (for example rename it to `checkpoints\sale_old_<date>`), and start again. The job gets a new stream id and re-reads every file in `landing\sale\`. Nothing is counted twice, because every event already stored has the same key and is skipped; the cost is time to re-read the folder.
- **Never** drop the database schema `kk_<run>`: it is Nana's data and the only record of what has been counted.

## 8. Where things are

| What | Where |
|---|---|
| Job log, one line per batch | `checkpoints\<run>\job.log` |
| Error messages | `checkpoints\<run>\job.err` |
| Which files are done | Spark checkpoint `checkpoints\<run>\spark\`, and table `batch_files` in the schema |
| Proof reports | `reports\reconcile_<run>_run<N>.txt` |
| Tables | PostgreSQL, schema `kk_<run>` |
| Reasons a row is set aside | table `reason_codes` in the schema |

## 9. The plain engine (recommended for the trial)

The plain-Python engine (`jobs\poll_events.py`) runs in the same `spark` container, reads the same folder with the same rules, and writes each batch through the same code and SQL in one transaction, so the tables, the scoreboard, the alert and the reconciliation are exactly as above (`decisions\ADR-004-is-spark-justified.md`). Keep one engine per run: restart a run with the same engine it was started with.

| To | Run | You should see |
|---|---|---|
| Start | `python tools\run_all.py start --run sale --engine plain` | as for Spark (section 2): `clock:` lines, `applied sql/<file>` lines, `job started`, `DONE` |
| Stop | `python tools\run_all.py stop --run sale` (the same command for both engines) | `job for run sale stopped after its current batch`, `DONE` |
| Check | `python tools\run_all.py status --run sale` (the same command) | `state: HEALTHY`, `checkpoint: no Spark checkpoint (plain engine, or no batch planned yet)`, `DONE` |

The freshness alert, the reconciliation and drill 2 (section 6, with `--engine plain` on the start in step 4) are the same.

**How its recovery differs from Spark's (drill 1).**

- **Its only memory is `batch_files`**, inside Nana's schema, written in the same transaction as the rows. There is no checkpoint folder, so section 7 does not apply and there is nothing to keep or move aside.
- **The batch in flight is in `job.log`, not in `status`.** The plain engine writes a `planned` line before each batch; after a kill, the last `planned` line without a matching `"batch"` line is the batch that was in flight (section 5, step 2).
- **On restart it does not replay a planned batch.** It lists the folder again and takes every settled file not in `batch_files`. The lost batch's files are read again, possibly together with files that landed since, under the same batch number (the next after the last one in the database). Nothing is counted twice, because a committed batch's files are in `batch_files` and its events' keys are already stored.
- **Restart is faster:** 3 s from `start` to `started`, against 10 s for Spark (section 4).
- Recovery steps: section 5 steps 1, 3, 4 (with `--engine plain`), 5 (expect `HEALTHY` and `waiting: 0`), 6 and 7. Proven by its own kill test: `reports\reconcile_plainkill_run1.txt`, `reports\compare_drill_plainkill_run1.txt`.

## 10. Checking against Finance

The view `daily_purchases` (`sql\006_daily_purchases.sql`) gives, per day, the purchases stored and their value in GHS. Days are UTC days, which in Ghana (UTC+0) are the business days.

1. `python tools\daily_purchases.py --run sale`. Expect one line per day, an `all days` line, and `DONE`.
2. Put Finance's daily totals next to it, day by day. Both the number of purchases and the value must be equal, to the pesewa.
3. If a day differs, check first the purchases that were set aside: the last reconciliation report (section 2) lists them under `set aside by reason` as `purchase_price_unusable` and `purchase_quantity_invalid`. These are orders Finance may have counted but the feed gave no usable price or quantity for (`decisions\ADR-006-row-level-rules.md`). Then check the day a purchase is counted on: the list counts it on the day it happened, so if Finance books purchases by the day they arrived, a late one falls on different days in the two lists (in `reports\daily_purchases_main_run1.txt`, one purchase of GHS 2,458.68 is on 18 December while the other 860 are on the 19th).
4. If those do not explain it, run the reconciliation again (section 2): every check must say PASS. A late purchase is added to the day it happened when it arrives, so a recent day's figure can still grow; compare it again once that day's files have all landed.
