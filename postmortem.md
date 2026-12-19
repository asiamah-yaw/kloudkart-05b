# Post-mortem: the streaming job killed in the middle of a batch (drill 1)

Author: Yaw Omari Asiamah. Date: 2026-12-19.

**What this covers.** The drill 1 scenario, run on 19 December 2026 on its own run (`drillw`, schema `kk_drillw`), on the final code (Spark job, settle rule on), before the instructor's unannounced drills. The generator fed the normal pace for 10 minutes; the freshness watcher ran from the start; `tools/kill_mid_batch.py` killed the Spark container the moment a batch was planned and not finished, so the kill landed mid-batch by construction, not by luck. Everything after the kill followed `runbook.md` section 5, starting only when the alert email arrived. This document is blameless: it describes what the system allowed to happen, not who did what. All times are UTC; the Spark container was at 2 CPUs and 4 GiB.

An earlier rehearsal without the watcher (run `drill`, `reports/reconcile_drill_run1.txt`) recovered the same way but could not time detection; it produced the first three follow-up actions below.

## Summary

The Spark container was killed at 21:30:05 with batch 11 planned and not committed. The freshness alert emailed **FIRING** at 21:30:44, 38 seconds later. The on-call person followed the runbook, the job resumed from its checkpoint, re-ran batch 11 with the same 84 lines, caught up, and the alert sent **CLEARED** at 21:32:03, 1 minute 57 seconds after the kill. No number Nana could see was wrong at any point; they were only late. The reconciliation after the feed finished passed all 6 checks (`reports/reconcile_drillw_run1.txt`).

## Timeline

| Time (UTC) | Event | Source |
|---|---|---|
| 21:28:47 | The job starts on run `drillw` | `reports/logs/job_drillw.log`, first `started` |
| 21:28:54 | The generator writes its first file; one every 3 s for 10 minutes | `reports/logs/generator_drillw_run1.log` |
| 21:30:01.554 | Batch 10 commits: the last batch before the kill | `reports/logs/job_drillw.log` |
| 21:30:05.929 | **The Spark container is killed** with batch 11 planned and not finished | `reports/logs/kill_drillw.log` (`finished_before_kill: false`) |
| 21:30:28 | First watcher check above 30 s: oldest waiting file 34.3 s | `reports/alert_drillw_run1.txt`, checks above the threshold |
| 21:30:44 | Second check in a row above 30 s (49.9 s): **FIRING** email, in the inbox at 21:30:44.938 | `reports/alert_drillw_run1.txt` |
| 21:30:48 | On call, runbook section 5 step 1: `status` cannot reach the Spark container | `reports/logs/status_drillw.log` |
| 21:30:52 | `docker compose up -d`, then `status`: `STOPPED`, planned 11, finished 10, last batch in the database 10, so batch 11 rolled back (step 2) | `reports/logs/status_drillw.log`; checkpoint line read on screen |
| 21:31:06.597 | The job starts again with the same stream id, so it resumes the same checkpoint (step 4) | `reports/logs/job_drillw.log`, second `started` |
| 21:31:17.745 | Batch 11 re-runs with the same 84 lines and commits | `reports/logs/job_drillw.log` |
| 21:31:22.525 | Batch 12 takes the 1,967 lines that landed meanwhile | `reports/logs/job_drillw.log` |
| 21:32:03 | Second check in a row back under 30 s: **CLEARED** email | `reports/alert_drillw_run1.txt` |
| 21:32:15 | `status`: `HEALTHY` (step 5) | `reports/logs/status_drillw.log` |
| 21:39:52 | Feed finished, `waiting: 0` | `reports/logs/status_drillw.log` |
| after 21:39:52 | Reconciliation: 6 checks, all PASS; 15,639 = 15,255 + 131 + 253 + 0 | `reports/reconcile_drillw_run1.txt` |

**What was in flight.** Batch 11 (84 lines). Spark had recorded the plan (which files belong to batch 11) but not its completion, and its transaction had not committed, so the database held nothing from it, not even half a batch. On restart Spark found batch 11 planned but not finished and ran exactly the same files again. Had the kill come after the commit but before Spark recorded completion, the batch log's guard (keyed on stream id and batch id) would have skipped the repeat (`decisions/ADR-001-writing-to-postgresql.md`); this drill did not produce that case.

## Detection, and how long it took

**38 seconds**, from the kill (21:30:05.929) to the watcher check that sent FIRING (21:30:44); the email was in the inbox under a second later (21:30:44.938). The alert, not the person who caused the failure, detected it. It cannot be much faster with these settings: the oldest waiting file has to pass 30 s, then a second check 15 s later confirms it (`freshness_alert.md`).

**Response: 22 seconds** from the email to the job running again (21:31:06.597), following the runbook. **Recovery: 1 minute 57 seconds** from the kill to CLEARED (21:32:03).

## Effect on Nana's numbers, and for how long

- **Correctness: none.** Batch 11 never committed, re-ran with the same lines, and every line of the feed is either stored once or set aside with a reason: 15,639 = 15,255 + 131 + 253 + 0, and 15,255 rows, 15,255 keys (`reports/reconcile_drillw_run1.txt`).
- **Freshness: frozen for 1 minute 16 seconds, target missed for about 1 minute 35 seconds.** No batch committed between 21:30:01.554 and 21:31:17.745, so the scoreboard did not move for 76 s. The watcher saw the 30-second target broken from 21:30:28 until the all-clear at 21:32:03. The worst file waited 83.1 s from landing to queryable (`reports/alert_drillw_run1.txt`, checks above the threshold).

## Contributing factors

- **Nothing restarts the job by itself.** The job runs inside the Spark container; when the container dies, the job stays down until a person acts. The 22-second response was the on-call person reading the email and following the runbook.
- **The alert waits on purpose.** A 30-second threshold and 2 confirmations 15 s apart put a floor of about 30 to 45 seconds on detection; this was chosen so that one slow batch does not page anyone (`freshness_alert.md`).
- **Spark restarts cold.** The re-run of batch 11 took 7.4 s, against about 1 s for a warm batch, and the next batch had 1,967 lines of backlog (`reports/logs/job_drillw.log`, `seconds`).

## What went well

- The design held as intended: one transaction per batch meant a kill could not leave half a batch in the tables.
- The alert fired exactly once and cleared exactly once: 44 checks, 5 above 30 s, 2 emails (`reports/alert_drillw_run1.txt`).
- The runbook was enough on its own: each step said what to type and what to expect, and the `status` lines matched what was seen.
- The outage is timed end to end from logs, and the proof is mechanical: the reconciliation compares every file's lines with what the database recorded.

## Follow-up actions

| Action | Owner | Status |
|---|---|---|
| Tell the on-call person to start the freshness watcher with the job | Yaw Omari Asiamah | Done: `runbook.md`, section 2 |
| Make `tools/run_all.py start` and `status` warn when no freshness watcher is running for the run | Yaw Omari Asiamah | Done: they print `freshness watcher: WARNING` when no watcher has checked the run in the last 60 s |
| Log each `status` check with its time, so detection and response can be measured | Yaw Omari Asiamah | Done: `checkpoints/<run>/status.log`; used for this timeline (`reports/logs/status_drillw.log`) |
| Repeat the drill with the watcher running, and measure detection | Yaw Omari Asiamah | Done: this drill, 38 s |
| Write the `checkpoint:` line (planned, finished, last batch in the database) into `status.log` too; at 21:30:52 it was read on screen only | Yaw Omari Asiamah | Open |
| Decide whether the job should restart on its own after a container restart, to cut the response time | Yaw Omari Asiamah | Open |
