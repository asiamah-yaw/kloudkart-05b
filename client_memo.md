# Memo to Nana

**From:** Yaw Omari Asiamah
**Date:** 19 December 2026
**Subject:** Live shopper numbers: what works, what it is safe to trust, and whether it is the right size

## What I found

The shopper feed is messier than it looks, and three problems alone would have made the purchase figure wrong. A re-sent afternoon of files would have counted 56% of a day's purchases twice. Ten purchases priced in pesewas instead of cedis would have tripled the day's sales value. And one purchase in seven arrives under a different name ("checkout") and would have been missed. All three are now caught, along with 13 smaller problems. Every row that arrives is either counted once or set aside with a reason, so nothing disappears silently.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Shopper events queryable within 30 seconds | **Met.** Typically 5 seconds, slowest 13 seconds, over a 20-minute run | `reports/latency_live_run1.txt` |
| Purchases that match exactly, nothing counted twice | **Met.** Every row of the test feed reconciled: 861 purchases, GHS 1,887,828.67 | `reports/reconcile_main_run1.txt` |
| Survives a re-sent afternoon and late or out-of-order files | **Met.** Half the day's files sent again: 0 extra events, totals unchanged | `reports/reconcile_main_run2.txt` |
| A live scoreboard per category, updating during a promotion | **Met.** Every minute and every 5 minutes, always equal to the events behind it | `reports/check_board_drill2_run1.txt` |
| To hear from the system when numbers go stale | **Met.** An email 45 seconds after the system stopped, and an all-clear when it caught up | `reports/alert_live_run1.txt` |
| Proof from a real run | **Met.** Every figure here is from a run on 19 December | the files listed |
| Extra: a flag when shoppers add to cart but stop buying | **Built.** Shows, per category and every 5 minutes, where a discount stops converting | `reports/cart_watch_main_run1.txt` |

**Re-upload risk: no, a re-sent afternoon cannot inflate your numbers**, neither the purchase totals nor the scoreboard. Every event is stored once under a fingerprint of its contents, and the scoreboard only counts events the moment they are first stored. I tested this by sending half the day's files a second time; nothing changed. I also stopped the system in the middle of writing and restarted it: it redid the unfinished work and counted nothing twice.

**Is it the right size? Yes, with room to spare, and it costs no extra money.** Today's feed brings about 26 events a second. On a fixed share of an ordinary laptop (2 processor cores and 4 GB of memory), the system stayed under 30 seconds up to 200 a second, and first fell behind at 240. Tripling plus a flash sale is about 160 a second, and passed twice. So it is bigger than today needs; a simpler program could probably handle today's volume too. I kept it because it is built, proven, and grows without being rewritten.

## What I recommend

1. Run it for the fashion sale as it is, with the cart flag on the analyst's screen.
2. Name one person on call for the alert email; the one-page instructions tell them what to do.
3. Plan more computing power once sustained traffic passes about 150 events a second, roughly six times today.
4. Keep the folder feed for now; moving to a message queue is not needed at this volume.

## What I could not stand behind

- **Finance's own figures.** I matched purchases against the feed, not against Finance's books; the first real day should be checked side by side.
- **Real production files and a full day.** All tests used the web team's simulator, in runs of up to 20 minutes, on a laptop rather than a server.
- **Half-written files.** The feed may deliver a file before it is fully written. In every test run each file was read in full, but the problem itself never occurred, so the protection against it is untested.
- **The simpler alternative.** Its capacity is an estimate; I did not build it.
