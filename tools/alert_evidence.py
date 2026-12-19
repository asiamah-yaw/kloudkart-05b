"""Save the freshness alert's evidence for a run as a report.

Run on the host after the watcher has been stopped (Ctrl+C):
    python tools/alert_evidence.py --run live --run-number 1

Writes reports/alert_<run>_run<N>.txt with: every check where an email was sent
(from checkpoints/<run>/freshness.log), the number of checks above and below the
30 s threshold, and the emails Mailpit received (its API, port 8025 by default).
Standard library only; refuses to overwrite a report.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import urllib.request

from stack import FRESHNESS_TARGET_SECONDS, REPO



def main() -> int:
    ap = argparse.ArgumentParser(description="Save the alert's evidence for a run.")
    ap.add_argument("--run", required=True)
    ap.add_argument("--run-number", type=int, required=True)
    ap.add_argument("--mailpit", default="http://localhost:8025", help="Mailpit web address")
    args = ap.parse_args()
    report = REPO / "reports" / f"alert_{args.run}_run{args.run_number}.txt"
    if report.exists():
        print(f"STOPPED: reports/{report.name} already exists; use the next --run-number")
        return 1
    log = REPO / "checkpoints" / args.run / "freshness.log"
    if not log.is_file():
        print(f"STOPPED: checkpoints/{args.run}/freshness.log not found")
        return 1
    checks = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines() if line.startswith("{")]
    try:
        with urllib.request.urlopen(f"{args.mailpit}/api/v1/messages?limit=50", timeout=10) as response:
            messages = json.load(response).get("messages", [])
    except OSError as error:
        print(f"STOPPED: Mailpit not reachable at {args.mailpit}: {error}")
        return 1
    over = [c for c in checks if max(c["oldest_waiting_s"], c["worst_committed_s"]) > FRESHNESS_TARGET_SECONDS]
    lines = [
        f"# report: alert_{args.run}_run{args.run_number}",
        f"# written (UTC): {dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')}",
        f"# command: python tools/alert_evidence.py --run {args.run} --run-number {args.run_number}",
        f"# source: checkpoints/{args.run}/freshness.log and Mailpit's inbox",
        "",
        f"checks: {len(checks)}, first {checks[0]['time'] if checks else '-'}, last {checks[-1]['time'] if checks else '-'}",
        f"checks above {FRESHNESS_TARGET_SECONDS} s: {len(over)}; emails sent by the watcher: "
        f"{sum(1 for c in checks if c['sent'])}",
        "",
        "checks that sent an email:",
    ]
    lines += [f"  {c['time']}  {c['sent']}  oldest waiting {c['oldest_waiting_s']} s, "
              f"worst committed {c['worst_committed_s']} s, files waiting {c['waiting']}" for c in checks if c["sent"]]
    lines += ["", "checks above the threshold:"]
    lines += [f"  {c['time']}  oldest waiting {c['oldest_waiting_s']} s, worst committed {c['worst_committed_s']} s"
              for c in over]
    lines += ["", f"Mailpit inbox ({len(messages)} messages, newest first):"]
    lines += [f"  {m.get('Created', '')}  {m.get('Subject', '')}" for m in messages]
    report.write_bytes(("\n".join(lines) + "\n").encode("utf-8"))
    print(f"wrote reports/{report.name}")
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
