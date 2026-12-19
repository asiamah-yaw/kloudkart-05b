# Post-mortem: the streaming job killed in the middle of a batch (drill 1, rehearsal)

Author: Yaw Omari Asiamah. Date: 2026-12-19.

**What this covers.** This is the drill 1 scenario, run as a rehearsal on 19 December 2026 on its own run (`drill`, schema `kk_drill`), before the instructor's unannounced drills. The job was killed on purpose; everything after the kill followed `runbook.md` only. This document is blameless: it describes what the system allowed to happen, not who did what. All times are UTC, and every figure was measured with the Spark container at 2 CPUs and 4 GiB.

## Summary

The streaming job was killed while it was reading the first batch of a 120-file backlog. Nothing had been written to the database for that batch, so no number Nana could see was wrong at any point; they were only late. The job was restarted from its checkpoint, re-ran the same batch with the same files, and committed it 5 minutes 17 seconds after the kill. A reconciliation against the feed then showed every line accounted for and nothing stored twice (`reports/reconcile_drill_run1.txt`).

## Timeline

| Time (UTC) | Event | Source |
|---|---|---|
| 13:35:20 to 13:41:18 | The generator writes 120 files (9,501 data lines) into `landing/drill/`; no job is running yet | file times in `landing/drill/` |
| 13:44:09 | The job starts on run `drill` | `checkpoints/drill/job.log`, `started` |
| 13:44:11 | Spark plans batch 0: all 120 files. The plan is written to the checkpoint, before any row is read | `checkpoints/drill/spark/offsets/0` |
| 13:44:15 | Last line written by the job: reading task 51 of 120 has finished. **The Spark container is killed here** | `checkpoints/drill/job.err`, last line |
| 13:44:15 to 13:49:17 | No job running. Following `runbook.md`: `status` cannot reach the Spark container, so `docker compose up -d` brings it back (section 3); `status` then reports `STOPPED (no job process)` and `checkpoint: last batch planned 0, last batch finished None` (section 5) | `runbook.md`, sections 3 and 5 |
| 13:49:17 | The job starts again, with the same stream id as before, so it resumes the same checkpoint | `checkpoints/drill/job.log`, second `started` |
| 13:49:32 | Batch 0 is re-run with the same 120 files and committed in one transaction: 9,288 inserted, 65 duplicates, 148 set aside | `checkpoints/drill/job.log`, `batch`; `checkpoints/drill/spark/commits/0` |
| after 13:49:32 | Reconciliation: 6 checks, all PASS | `reports/reconcile_drill_run1.txt` |

## What was in flight when it died, and what happened to it

Batch 0 covered all 120 files. Spark had recorded the plan (which files belong to batch 0) but not its completion, and our code had not yet reached the database: rows are only copied in and processed after Spark has read and parsed the whole batch, all in one transaction. So at the moment of the kill the database held nothing from batch 0, not even a half batch. On restart, Spark found batch 0 planned but not finished and ran exactly the same 120 files again. Had the kill come after the transaction committed but before Spark recorded completion, the batch log's guard (keyed on stream id and batch id) would have skipped the repeat; this case is argued in `decisions/ADR-001-writing-to-postgresql.md` but was not the case this rehearsal produced.

## Detection

**Not measured in this rehearsal.** The kill was deliberate, so the person running it knew at once, and the freshness watcher was not running on this run. In a real incident, detection would have depended on someone looking at the scoreboard or running `status`. On the later live run, with the watcher running, the same kind of stop was detected and emailed 45 seconds after the job stopped (`reports/alert_live_run1.txt`).

## Effect on Nana's numbers, and for how long

- **Correctness: none.** No row from the interrupted batch was ever visible, and after recovery every one of the 9,501 data lines is either stored once or set aside with a reason: 9,501 = 9,288 + 65 + 148 + 0, and 9,288 rows, 9,288 keys (`reports/reconcile_drill_run1.txt`).
- **Freshness: missed for about 5 minutes.** From the kill at 13:44:15 to the commit at 13:49:32 is 5 minutes 17 seconds. The files had already been waiting since they landed (the oldest from 13:35:20), because this rehearsal started the job on a backlog; for a file landing at the moment of the kill, the wait would have been the same 5 minutes 17 seconds.

## Contributing factors

- **Nothing watched the job.** The freshness watcher is a separate process and was not started for this run. At the time, the runbook did not tell the on-call person to start it.
- **Restart takes minutes, not seconds.** Bringing the container back and starting Spark again took most of the 5 minutes; the batch itself took 9.7 s once it ran.
- **One large first batch.** Starting on a backlog put 120 files in one batch, so the kill threw away more reading work than it would in normal running, where a batch holds a few files.

## What went well

- The design held exactly as intended: one transaction per batch meant a kill could not leave half a batch in the tables.
- The runbook was enough on its own: each step said what to type and what to expect, and `status` showed the planned-but-unfinished batch directly.
- The proof is mechanical, not a judgement: the reconciliation compares every file's lines with what the database recorded.

## Follow-up actions

| Action | Owner | Status |
|---|---|---|
| Tell the on-call person to start the freshness watcher with the job | Yaw Omari Asiamah | Done: `runbook.md`, section 2 |
| Make `tools/run_all.py start` warn when no freshness watcher is running for the run, so watching does not depend on remembering | Yaw Omari Asiamah | Open |
| Log each `status` check with its time, so the next drill's detection time can be measured, not estimated | Yaw Omari Asiamah | Open |
| Repeat this drill during live feeding, with the watcher running, and replace this post-mortem with that run's timeline | Yaw Omari Asiamah | Open: for the instructor's drill |
