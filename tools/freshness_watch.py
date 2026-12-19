"""Freshness alert: email when data stops being fresh, and again when it recovers.

Run on the host (it must survive the Spark container dying), in its own window:
    docker compose --profile alerts up -d          # Mailpit: inbox at http://localhost:8025
    python tools/freshness_watch.py --run main

Every CHECK_SECONDS it measures staleness = the larger of
  - the age of the oldest file in landing/<run>/ not yet in the database, and
  - the worst landed-to-queryable time of files committed since the last check.
It sends FIRING after CONFIRM_CHECKS checks in a row above THRESHOLD_SECONDS, then
stays quiet (one reminder every REMIND_MINUTES while still firing), and sends
CLEARED after CONFIRM_CHECKS checks in a row back under the threshold. So a slow
flash sale produces one alert and one all-clear, not an email every minute.
Each check is one JSON line in checkpoints/<run>/freshness.log. Ctrl+C stops it.
Standard library only; nothing here reads .env.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import smtplib
import sys
import time
from email.message import EmailMessage

from stack import REPO, psql_rows

THRESHOLD_SECONDS = 30       # the brief's freshness bar
CHECK_SECONDS = 15           # half the bar: a breach is seen within 15 s
CONFIRM_CHECKS = 2           # 2 checks in a row, so one slow batch does not page anyone
REMIND_MINUTES = 15          # while still firing, one reminder per 15 minutes
ALERT_TO = "on-call@kloudkart.example"
ALERT_FROM = "freshness-watch@kloudkart.example"


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def staleness(run: str, since: dt.datetime) -> tuple[float, float, int]:
    """(oldest waiting file age, worst landed-to-queryable since `since`, files waiting)."""
    schema = f"kk_{run}"
    done = {r[0] for r in psql_rows(schema, "select distinct file_name from batch_files")}
    now = utc_now().timestamp()
    waiting = [p for p in (REPO / "landing" / run).glob("events_*.csv") if p.name not in done]
    oldest = max((now - p.stat().st_mtime for p in waiting), default=0.0)
    worst = psql_rows(schema, "select coalesce(max(extract(epoch from landed_to_queryable)), 0) from batch_files "
                              f"where committed_at > '{since.isoformat()}'::timestamptz")
    return oldest, float(worst[0][0]), len(waiting)


def send(smtp_host: str, smtp_port: int, subject: str, body: str) -> None:
    """One email to the on-call inbox (Mailpit in this lab)."""
    message = EmailMessage()
    message["From"], message["To"], message["Subject"] = ALERT_FROM, ALERT_TO, subject
    message.set_content(body)
    with smtplib.SMTP(smtp_host, smtp_port, timeout=10) as smtp:
        smtp.send_message(message)


def body(run: str, state: str, seconds: float, waiting: int) -> str:
    return (f"Run: {run}\nState: {state}\nData age: {seconds:.0f} s (target {THRESHOLD_SECONDS} s)\n"
            f"Files waiting: {waiting}\nTime (UTC): {utc_now().isoformat(timespec='seconds')}\n\n"
            "Who acts: the on-call teammate.\n"
            f"First action: python tools/run_all.py status --run {run}, then runbook.md section 4.\n")


def main() -> int:
    ap = argparse.ArgumentParser(description="Email when a run's data stops being fresh.")
    ap.add_argument("--run", required=True)
    ap.add_argument("--smtp-host", default="localhost")
    ap.add_argument("--smtp-port", type=int, default=1025, help="Mailpit's published SMTP port")
    args = ap.parse_args()
    log_path = REPO / "checkpoints" / args.run / "freshness.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    firing, above, below, last_sent = False, 0, 0, 0.0
    since = utc_now()
    print(f"watching run {args.run}: threshold {THRESHOLD_SECONDS} s, check every {CHECK_SECONDS} s; Ctrl+C to stop")
    try:
        while True:
            checked = utc_now()
            oldest, worst, waiting = staleness(args.run, since)
            since = checked
            age = max(oldest, worst)
            above, below = (above + 1, 0) if age > THRESHOLD_SECONDS else (0, below + 1)
            event = None
            if not firing and above >= CONFIRM_CHECKS:
                firing, event = True, "FIRING"
            elif firing and below >= CONFIRM_CHECKS:
                firing, event = False, "CLEARED"
            elif firing and time.monotonic() - last_sent > REMIND_MINUTES * 60:
                event = "STILL FIRING"
            if event:
                send(args.smtp_host, args.smtp_port,
                     f"[Kloud Kart] Freshness {event}: run {args.run}, data {age:.0f} s old",
                     body(args.run, event, age, waiting))
                last_sent = time.monotonic()
            line = {"time": checked.isoformat(timespec="seconds"), "oldest_waiting_s": round(oldest, 1),
                    "worst_committed_s": round(worst, 1), "waiting": waiting, "firing": firing, "sent": event}
            with open(log_path, "a", encoding="utf-8", newline="\n") as log:
                log.write(json.dumps(line) + "\n")
            print(json.dumps(line), flush=True)
            time.sleep(CHECK_SECONDS)
    except KeyboardInterrupt:
        print("DONE")
        return 0
    except (RuntimeError, OSError) as error:
        print(f"STOPPED: {error}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
