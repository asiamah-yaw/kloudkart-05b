-- daily_purchases: purchases and their value per day, to put next to Finance's daily totals
-- (runbook.md, section 10). A view: it stores nothing and is computed from raw_events each
-- time it is read, so it cannot drift from the events it counts.
--
-- Same definitions as the reconciliation (jobs/reconcile.py): a purchase is a stored event of
-- kind 'purchase', counted once (ADR-002); its value is quantity times unit price in GHS.
-- Purchases set aside in quarantine are not counted.
--
-- day is the calendar day of the event time in UTC. Ghana is on UTC all year (UTC+0, no
-- daylight saving), so a UTC day is the same as a Ghana business day. A late purchase is
-- counted on the day it happened, not the day it arrived (ADR-003).

create or replace view daily_purchases as
select (event_time at time zone 'UTC')::date                     as day,
       count(*)                                                 as purchases,
       coalesce(sum(quantity * unit_price_ghs), 0)::numeric(14, 2) as purchase_value_ghs
from raw_events
where kind = 'purchase'
group by 1;
