# Freshness alert

Author: Yaw Omari Asiamah. Date: 2026-12-19.

## Assumptions

1. The laptop running the watcher stays up. The watcher runs on the host so that it survives the Spark container dying, but nothing watches the watcher itself; `tools/run_all.py status` warns when no watcher has checked a run in the last 60 seconds.
2. Mailpit stands in for Kloud Kart's mail server, and `on-call@kloudkart.example` for the person on call, until Nana names one (`client_memo.md`, recommendation 2).
3. Staleness is measured from each file's modification time, as in `latency_report.md`.

## The problem it solves

Nana wants to hear from the system, not from a shopper, when the numbers stop being fresh. The pipeline meets the 30-second target while it runs (`latency_report.md`), but nothing in the pipeline itself notices when it stops running. A stopped job writes no error to the database; the scoreboard simply stops moving, and during a flash sale that looks exactly like a quiet minute.

## What I built

`tools/freshness_watch.py`, a small watcher that runs on the host, outside the Spark container, so that it survives the container dying. Every 15 seconds it measures **staleness**, the larger of two figures:

- the age of the oldest file in the landing folder that is not yet in the database (this catches a job that has stopped or hung, when nothing is being committed at all);
- the worst landed-to-queryable time of the files committed since the last check (this catches a job that is running but falling behind).

When staleness has been above 30 seconds for 2 checks in a row, it emails **FIRING** to the on-call address. When it has been back at or under 30 seconds for 2 checks in a row, it emails **CLEARED**. While still firing, it sends one reminder every 15 minutes and nothing else. Each check is written as one JSON line to `checkpoints/<run>/freshness.log`. The email goes through the local mail catcher (Mailpit, in the `alerts` profile of `docker-compose.yml`), whose inbox is at `http://localhost:8025`. No password is involved: the catcher accepts mail without one.

**The settings, and why:**

| Setting | Value | Why | Cost if wrong |
|---|---|---|---|
| Threshold | 30 s | The brief's freshness bar; an alert on anything else would measure a different promise. | Lower would page people while the target is still met. |
| Check interval | 15 s | Half the threshold, so a breach is noticed within one more check. | Longer delays the alert; shorter adds load for no gain. |
| Confirmations | 2 checks in a row | One slow batch should not page anyone: on the final code the worst normal file was 11.1 s on the plain engine and 23.5 s on Spark (`reports/latency_liveplain_run1.txt`, `reports/latency_live2_run2.txt`), and under load single Spark files reached 25.7 s without breaking the target (`reports/load_r160_run4.txt`). | The alert comes 15 s later than it could. |
| Repeat | one reminder per 15 min while firing | A flash sale that stays slow produces one alert, then a reminder each quarter hour, then one all-clear. An email every minute would be ignored. | A second problem during a long incident is not announced separately. |

**Shown firing and clearing on a real run** (`reports/alert_live_run1.txt`; every check in `reports/logs/freshness_live.log`; run `live`, Spark container at 2 CPUs and 4 GiB):

| Time (UTC) | What happened |
|---|---|
| 14:02:06 | The generator starts the normal feed. The watcher has been checking since 13:59:48. |
| 14:12:13 | A stop is requested on purpose (`tools/run_all.py stop`); the job finishes the batches in progress. |
| 14:13:15 | The job has stopped (`reports/logs/job_live.log`, `stopped`); files keep landing. |
| 14:13:44 | First check above 30 s: oldest waiting file 42.9 s. |
| 14:14:00 | Second check above 30 s (58.7 s): **FIRING** email sent, in the inbox at 14:14:01. 45 s after the stop. |
| 14:16:27 | The job is restarted (`reports/logs/job_live.log`, second `started`) and catches up the waiting files in one batch. |
| 14:17:57 | Second check in a row back under 30 s: **CLEARED** email sent. |

Across the run: 88 checks, 15 of them above 30 s, and exactly 2 emails. No reminder was due, because the incident lasted under 15 minutes. The run's data was fully reconciled afterwards: nothing lost and nothing counted twice (`reports/reconcile_live_run1.txt`).

**Shown again on a crash, on the final code** (run `drillw`, the drill 1 rehearsal during a live feed, `reports/alert_drillw_run1.txt`, every check in `reports/logs/freshness_drillw.log`). The Spark container was killed in the middle of a batch at 21:30:05.929. The watcher, running outside the container, crossed 30 s at 21:30:28 and sent **FIRING** at 21:30:44, 38 seconds after the crash. The person on call followed `runbook.md` from that email and had the job running again at 21:31:06; **CLEARED** came at 21:32:03. 44 checks, 5 above 30 s, exactly 2 emails. Reconciled afterwards: `reports/reconcile_drillw_run1.txt`, ALL PASSED. The full timeline is in `postmortem.md`.

**Who acts on it, and what they do first.** The on-call teammate gets the email. Their first action is to run `python tools/run_all.py status --run <run>`, which says in one line whether the job is HEALTHY, STUCK or STOPPED, and how many files are waiting. Section 4 of `runbook.md` takes them from there: restart a stopped job, or follow the stuck-job steps. They tell Nana's analyst that the scoreboard is behind until the CLEARED email arrives, so nobody acts on a frozen number during a sale.

## What it is worth to Nana

During a promotion, Nana's team is watching the scoreboard to decide whether a discount is working. A frozen scoreboard during last month's phone-accessories sale would have looked like shoppers had stopped, the opposite of the truth. With the alert, the on-call person knows within 39 to 45 seconds that the numbers are stale (the crash rehearsal and the live stop test), before anyone acts on them, and the all-clear says when they can be trusted again. Because the counts are rebuilt exactly after a restart, a stale period costs time, not accuracy.

## What it cost

About 110 lines of standard-library Python, no new packages, and one small mail container that is already in the provided compose file. It runs as a separate process, so it must be started alongside the job (`runbook.md`, section 2). **Limits:** it watches one run at a time; it runs on the same laptop as the pipeline, so if the whole laptop goes down nobody is told; and it emails a local catcher, so in production it would need a real mail server or chat webhook, which is a one-line address change.
