-- Cart watch: categories where shoppers keep adding to cart but stop buying.
--
-- One view on scoreboard_5min (sql/004_scoreboard_5min.sql). It stores nothing and counts
-- nothing itself, so it is exactly as duplicate-safe as the scoreboard it reads.
-- For every 5-minute window and category it shows cart adds, purchases, the share of cart
-- adds matched by purchases (conversion), and the same share over the previous hour.
--
-- The rule, and why (improvement.md):
--   * a window is judged only if it has at least 100 cart adds, and the previous hour at
--     least 300; below that, chance alone moves conversion too much to mean anything;
--   * it is flagged CARTS NOT CHECKING OUT when its conversion is under half of the
--     previous hour's. At 100 cart adds and today's conversion (861 purchases for 4,017
--     cart adds), chance alone does this about 2 times in 1,000.
-- Conversion compares purchase events with cart-add events in the same window; a shopper
-- may add in one window and buy in the next, so a single window is a signal, not a verdict.

begin;

create or replace view cart_watch as
with w as (
    select window_start, category, cart_adds, purchases,
           sum(cart_adds) over hour_before as hour_cart_adds,
           sum(purchases) over hour_before as hour_purchases
    from scoreboard_5min
    window hour_before as (partition by category order by window_start
                           range between interval '60 minutes' preceding
                                     and interval '5 minutes' preceding)
)
select window_start,
       category,
       cart_adds,
       purchases,
       round(100.0 * purchases / nullif(cart_adds, 0), 1) as conversion_pct,
       round(100.0 * hour_purchases / nullif(hour_cart_adds, 0), 1) as previous_hour_pct,
       case
           when coalesce(hour_cart_adds, 0) < 300 then 'no baseline yet'
           when cart_adds < 100 then 'too few cart adds to judge'
           when purchases * 2 * hour_cart_adds < cart_adds * hour_purchases then 'CARTS NOT CHECKING OUT'
           else 'normal'
       end as status
from w;

commit;
