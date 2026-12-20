# Memo to Nana

**From:** Yaw Omari Asiamah
**Date:** 19 December 2026
**Subject:** Live shopper numbers: what works, what it is safe to trust, and whether it is the right size

## What I found

The shopper feed is messier than it looks, and three problems alone would have made the purchase figure wrong. In the web team's re-upload test (229 files sent again), 504 of a 20-minute run's 893 purchases, 56%, would have been counted twice. Ten purchases priced in pesewas instead of cedis would have tripled the day's sales value. And one purchase in seven arrives under a different name ("checkout") and would have been missed. All three are now caught, along with 13 smaller problems. Every row that arrives is either counted once or set aside with a reason, so nothing disappears silently.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Shopper events queryable within 30 seconds | **Met.** With the recommended plain program: typically 8.7 seconds, slowest 11.1, over a 15-minute live run (with the big-data engine: 12.5 and 23.5) | `reports/latency_liveplain_run1.txt`, `reports/latency_live2_run2.txt` |
| Purchases that match exactly, nothing counted twice | **Met.** Every row of the test feed reconciled: 861 purchases, GHS 1,887,828.67 | `reports/reconcile_main_run1.txt` |
| Survives a re-sent afternoon and late or out-of-order files | **Met.** My own re-upload test, separate from the web team's: 199 of the run's 399 files sent again, 0 extra events, totals unchanged | `reports/reconcile_main_run1.txt` (before), `reports/reconcile_main_run2.txt` (after) |
| A live scoreboard per category, updating during a promotion | **Met.** Every minute and every 5 minutes, always equal to the events behind it | `reports/check_board_drill2_run1.txt` |
| To hear from the system when numbers go stale | **Met.** In a crash rehearsal during a live feed, an email 38 seconds after the crash and an all-clear 1 minute 57 seconds after it | `reports/alert_drillw_run1.txt` |
| Extra: a flag when shoppers add to cart but stop buying | **Built.** Shows, per category and every 5 minutes, where a discount stops converting | `reports/cart_watch_main_run1.txt` |

**Re-upload risk: no, a re-sent afternoon cannot inflate your numbers**, neither the totals nor the scoreboard. Every event is stored once under a fingerprint of its contents, and the scoreboard only counts an event when it is first stored. Every figure here comes from a test run on 19 December.

**Do you have big data, and is a big-data engine worth it? No, and no.** Today's feed brings about 26 events a second; tripling plus a flash sale is about 158. I built the job twice, with a big-data engine and as a plain program, and tested both on the same share of a laptop (2 processor cores, 4 GiB memory). Both store exactly the same numbers and survive a crash. The big-data engine kept up to 240 events a second; the plain program to 2,400, about 90 times today, and faster at every step (`reports/load_r240_run4.txt`, `reports/plain_r2400_run1.txt`). I recommend the plain program, keeping the big-data engine in reserve for outgrowing one machine.

## What I recommend

1. Run the plain program for the fashion sale, with the cart flag on the analyst's screen.
2. Name one person on call for the alert email; the on-call instructions (`runbook.md`) tell them what to do.
3. Plan a bigger machine, or a move back to the big-data engine, once sustained traffic passes about 1,800 events a second, roughly 70 times today.
4. Keep the folder feed for now; moving to a message queue is not needed at this volume.

## What I could not stand behind

- **Finance's own figures.** Purchases match the feed, not yet Finance's books. A daily side-by-side list is ready and waits only on Finance's figures.
- **Real production files and a full day.** All tests used the web team's simulator, in runs of up to 20 minutes, on a laptop rather than a server.
- **How often half-written files happen for real.** When I forced one, the first version silently lost half its rows. The system now waits until a file has stopped changing for 6 seconds, and the same test keeps every row (`reports/reconcile_halfws2_run1.txt`); how often it happens in the real feed is unknown.
- **The ceilings on a server.** Measured on a busy laptop; treat the 2,400 as a guide.
