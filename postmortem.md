# Post-mortem: the streaming job killed in the middle of a batch (drill 1, rehearsal)

Author: Yaw Omari Asiamah. Date: 2026-12-19.

**What this covers.** This is the drill 1 scenario, run as a rehearsal on 19 December 2026 on its own run (`drill`, schema `kk_drill`), before the instructor's unannounced drills. The job was killed on purpose; everything after the kill followed `runbook.md` only. This document is blameless: it describes what the system allowed to happen, not who did what. All times are UTC, and every figure was measured with the Spark container at 2 CPUs and 4 GiB.

## Summary

The streaming job was killed while it was reading the first batch of a 120-file backlog. Nothing had been written to the database for that batch, so no number Nana could see was wrong at any point; they were only late. The job was restarted from its checkpoint, re-ran the same batch with the same files, and committed it 5 minutes 17 seconds after the kill. A reconciliation against the feed then showed every line accounted for and nothing stored twice (`reports/reconcile_drill_run1.txt`).

## Timeline

| Time (UTC) | Event | Source |
|---|---|---|
| 13:35:20 to 13:41:18 | The generator writes 120 files (9,501 data lines) into `landing/drill/`; no job is running yet | `reports/logs/generator_drill_run1.log`, first and last file names |
| 13:44:09 | The job starts on run `drill` | `reports/logs/job_drill.log`, first `started` |
| 13:44:11 | Spark plans batch 0: all 120 files. The plan is written to the checkpoint, before any row is read | `reports/logs/spark_drill_until_kill.log`, "Log offset set to 0 with 120 new files" |
| 13:44:15 | Last line written by the job: reading task 51 of 120 has finished. **The Spark container is killed here** | `reports/logs/spark_drill_until_kill.log`, last line (the Spark log up to the kill) |
| 13:44:15 to 13:49:17 | No job running. Following `runbook.md`: `status` cannot reach the Spark container, so `docker compose up -d` brings it back (section 3); `status` then reports `STOPPED (no job process)` and `checkpoint: last batch planned 0, last batch finished None` (section 5) | `status` output, read on screen and not saved (see the follow-up actions) |
| 13:49:17 | The job starts again, with the same stream id as before, so it resumes the same checkpoint | `reports/logs/job_drill.log`, second `started` |
| 13:49:32 | Batch 0 is re-run with the same 120 files and committed in one transaction: 9,288 inserted, 65 duplicates, 148 set aside | `reports/logs/job_drill.log`, `batch` |
| after 13:49:32 | Reconciliation: 6 checks, all PASS | `reports/reconcile_drill_run1.txt` |

## What was in flight when it died, and what happened to it

Batch 0 covered all 120 files. Spark had recorded the plan (which files belong to batch 0) but not its completion, and our code had not yet reached the database: rows are only copied in and processed after Spark has read and parsed the whole batch, all in one transaction. So at the moment of the kill the database held nothing from batch 0, not even a half batch. On restart, Spark found batch 0 planned but not finished and ran exactly the same 120 files again. Had the kill come after the transaction committed but before Spark recorded completion, the batch log's guard (keyed on stream id and batch id) would have skipped the repeat; this case is argued in `decisions/ADR-001-writing-to-postgresql.md` but was not the case this rehearsal produced.

## Detection

**Not measured in this rehearsal.** The kill was deliberate, so the person running it knew at once, and the freshness watcher was not running on this run. In a real incident, detection would have depended on someone looking at the scoreboard or running `status`. The drill was therefore repeated during a live feed with the watcher running; that rehearsal measured detection at 39 seconds (section "Second rehearsal" below).

## Effect on Nana's numbers, and for how long

- **Correctness: none.** No row from the interrupted batch was ever visible, and after recovery every one of the 9,501 data lines is either stored once or set aside with a reason: 9,501 = 9,288 + 65 + 148 + 0, and 9,288 rows, 9,288 keys (`reports/reconcile_drill_run1.txt`).
- **Freshness: missed for about 5 minutes.** From the kill at 13:44:15 to the commit at 13:49:32 is 5 minutes 17 seconds. The files had already been waiting since they landed (the oldest from 13:35:20), because this rehearsal started the job on a backlog; for a file landing at the moment of the kill, the wait would have been the same 5 minutes 17 seconds.

## Contributing factors

- **Nothing watched the job.** The freshness watcher is a separate process and was not started for this run. At the time, the runbook did not tell the on-call person to start it.
- **Restart takes minutes, not seconds.** Bringing the container back and starting Spark again took most of the 5 minutes; the batch itself took 9.7 s once it ran (`reports/logs/job_drill.log`, `seconds`).
- **One large first batch.** Starting on a backlog put 120 files in one batch, so the kill threw away more reading work than it would in normal running, where a batch holds a few files.

## What went well

- The design held exactly as intended: one transaction per batch meant a kill could not leave half a batch in the tables.
- The runbook was enough on its own: each step said what to type and what to expect, and `status` showed the planned-but-unfinished batch directly.
- The proof is mechanical, not a judgement: the reconciliation compares every file's lines with what the database recorded.

## Follow-up actions

| Action | Owner | Status |
|---|---|---|
| Tell the on-call person to start the freshness watcher with the job | Yaw Omari Asiamah | Done: `runbook.md`, section 2 |
| Make `tools/run_all.py start` warn when no freshness watcher is running for the run, so watching does not depend on remembering | Yaw Omari Asiamah | Done: `start` and `status` print `freshness watcher: WARNING` when no watcher has checked the run in the last 60 s (`tools/run_all.py`) |
| Log each `status` check with its time, so the next drill's detection time can be measured, not estimated | Yaw Omari Asiamah | Done: every `status` appends a line with its time and state to `checkpoints/<run>/status.log` |
| Repeat this drill during live feeding, with the watcher running, and measure detection | Yaw Omari Asiamah | Done: section "Second rehearsal" below |

## Second rehearsal: the same failure during a live feed, with the alert running

Run `drillw`, on the final code (Spark job, settle rule on), 19 December 2026. The generator fed the normal pace for 10 minutes; the freshness watcher ran from the start; `tools/kill_mid_batch.py` killed the Spark container the moment a batch was planned and not finished, so the kill landed mid-batch by construction, not by luck. Everything after the kill followed `runbook.md` section 5, starting only when the alert email arrived.

| Time (UTC) | Event | Source |
|---|---|---|
| 21:28:47 | The job starts on run `drillw` | `reports/logs/job_drillw.log`, first `started` |
| 21:28:54 | The generator writes its first file; one every 3 s for 10 minutes | `reports/logs/generator_drillw_run1.log` |
| 21:30:01.554 | Batch 10 commits: the last batch before the kill | `reports/logs/job_drillw.log` |
| 21:30:05.929 | **The Spark container is killed** with batch 11 planned and not finished | `reports/logs/kill_drillw.log` (`finished_before_kill: false`) |
| 21:30:28 | First watcher check above 30 s: oldest waiting file 34.3 s | `reports/logs/freshness_drillw.log` |
| 21:30:44 | Second check above 30 s: **FIRING** email, in the inbox at 21:30:44.938 | `reports/alert_drillw_run1.txt` |
| 21:30:48 | On call, runbook step 1: `status` cannot reach the Spark container | `reports/logs/status_drillw.log` |
| 21:30:52 | `docker compose up -d`, then `status`: `STOPPED`, planned 11, finished 10, last batch in the database 10, so batch 11 rolled back (step 2) | `reports/logs/status_drillw.log`; checkpoint line read on screen |
| 21:31:06.597 | The job starts again with the same stream id (step 4) | `reports/logs/job_drillw.log`, second `started` |
| 21:31:17.745 | Batch 11 re-runs with the same 84 lines and commits | `reports/logs/job_drillw.log` |
| 21:31:22.525 | Batch 12 takes the 1,967 lines that landed meanwhile | `reports/logs/job_drillw.log` |
| 21:32:03 | **CLEARED** email | `reports/alert_drillw_run1.txt` |
| 21:32:15 | `status`: `HEALTHY` (step 5) | `reports/logs/status_drillw.log` |
| 21:39:52 | Feed finished, `waiting: 0` | `reports/logs/status_drillw.log` |
| after 21:39:52 | Reconciliation: 6 checks, all PASS; 15,639 = 15,255 + 131 + 253 + 0 | `reports/reconcile_drillw_run1.txt` |

**Detection: 39 seconds** from the kill (21:30:05.929) to the email (21:30:44.938). It cannot be much faster with these settings: the oldest waiting file has to pass 30 s, then a second check 15 s later confirms it (`freshness_alert.md`).

**Response: 22 seconds** from the email to the job running again (21:31:06.597), following the runbook. **Recovery: 1 minute 57 seconds** from the kill to CLEARED.

**Effect on Nana's numbers:** none on correctness: batch 11 never committed, re-ran with the same lines, and the reconciliation passed. Freshness was missed for the files that landed during the outage: the worst waited 83.1 s (`reports/alert_drillw_run1.txt`, checks above the threshold).

**What this rehearsal adds to the first:** the alert, not the person who caused the failure, detected it; the runbook's expected `status` lines matched what was seen; and the outage is now timed end to end from logs.
