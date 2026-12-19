# Improvement beyond the brief: a live "carts not checking out" watch

Author: Yaw Omari Asiamah. Date: 2026-12-19.

## Assumptions

1. A category's conversion over the previous hour is its normal level; a window is compared with that, not with a fixed figure.
2. Today's overall conversion, 861 purchases for 4,017 cart adds (`reports/reconcile_main_run1.txt`), is typical enough to size the rule's minimum counts.
3. A drop in conversion is the signal Nana means by "the discount is not working". A stock-out or a payment fault drops it too; the flag says where to look, not why.

## The problem it solves

Last month's phone-accessories flash sale is the example Nana keeps raising: shoppers were adding to cart without checking out, a clear sign the discount was not enough, and nobody saw it until the next morning's report. The live scoreboard now shows cart adds and purchases per category, but a person watching it during a sale still has to do the arithmetic in their head, window after window, for every category, and notice when the ratio drops. The scoreboard shows the numbers; it does not say which ones need attention.

## What I built

`sql/005_cart_watch.sql`, a view called `cart_watch`, applied with the rest of the SQL whenever the job starts. For every 5-minute window and category it shows:

- cart adds and purchases in the window;
- **conversion**: purchases as a share of cart adds, in the window;
- the same share over the **previous hour**, for that category;
- a **status**: `normal`, `CARTS NOT CHECKING OUT`, `too few cart adds to judge`, or `no baseline yet`.

**The rule.** A window is flagged `CARTS NOT CHECKING OUT` when its conversion is under half of the category's conversion over the previous hour. It is judged only when the window has at least 100 cart adds and the previous hour at least 300.

**Why those numbers.** Conversion jumps around by chance when there are few cart adds. At today's conversion, 861 purchases for 4,017 cart adds, about 21% (`reports/reconcile_main_run1.txt`), the chance that a perfectly normal window falls under half of that by luck alone is about 17 in 100 at 20 cart adds, 3 in 100 at 50, and 2 in 1,000 at 100 (binomial probabilities, worked out from those two counts: with p = 861 / 4,017 = 0.2143, half of it is 0.1072; a window of n cart adds is under half when it has at most k purchases, k = 2 at n = 20, 5 at n = 50 and 10 at n = 100; P(X ≤ k) = Σ C(n, i) pⁱ (1 − p)ⁿ⁻ⁱ for i = 0 to k gives 0.165, 0.029 and 0.0021). At 100, a flag almost always means something changed. Half the previous hour is a deliberately large drop: it catches a discount that has stopped working, not ordinary drift.

**How it is proven** (`reports/cart_watch_main_run1.txt`, from `tools/cart_watch_evidence.py`):

- **A planted test, PASS.** In a throwaway schema, one category converts steadily at 21% for an hour, then a window falls to 5.5%, then a window has only 60 cart adds. All 14 windows got exactly the label the rule says: the first two `no baseline yet`, the next ten `normal`, the drop `CARTS NOT CHECKING OUT`, the small one `too few cart adds to judge`. The feed itself never stops converting, so a planted case is the only way to see the flag fire.
- **The real run `main`, no false alarm.** 9 windows had enough traffic to be judged; all 9 were `normal`, and none was flagged. The other 136 had too little history behind them to judge (`no baseline yet`).

**It cannot count anything twice.** The view stores nothing and computes everything from the 5-minute scoreboard, which is proven equal to the raw events row by row, on run `main` itself (145 rows, 0 differences, `reports/check_board_main_run1.txt`) and on the drill 2 rehearsal (`reports/check_board_drill2_run1.txt`). If the scoreboard is right, the watch is right.

## What it is worth to Nana

During a sale, the question Nana needs answered is not "how many carts", but "is this discount working, and where is it not". The watch answers it in one line per category, about 5 minutes after the drop starts and with the previous hour as the yardstick, instead of the next morning. Had it run during the phone-accessories sale, that category would have shown `CARTS NOT CHECKING OUT` while there was still time to deepen the discount, and the analyst could have shown her the figures behind the flag in the same query. It also tells her when the numbers are too thin to judge, so a quiet window is not mistaken for a failing promotion.

## What it cost

About 45 lines of SQL and a 110-line evidence script; no new package, table or process. It adds no work to the pipeline's batches, because a view is only computed when someone reads it.

**Limits, stated plainly:**

- **Thin traffic.** In the `main` run, most category windows had fewer than 100 cart adds: the median was 5, the busiest 310 (`reports/cart_watch_main_run1.txt`). So at today's quieter times most windows are not judged. It is built for promotions, when traffic is high, which is when Nana needs it.
- **Carts and purchases are counted in the same window.** A shopper who adds at 10:04 and pays at 10:06 lands in two windows. Over 5 minutes and a large crowd this evens out, but a single window is a signal to look, not a verdict.
- **It is a view, not an alert.** Someone has to look at it, or point the scoreboard screen at it. Sending an email when the flag first appears would reuse the freshness watcher's design; I did not build it.
