-- Scoreboard per 5 minutes, alongside the per-minute scoreboard.
--
-- Added as a scoreboard change shipped while the pipeline is live (runbook.md, section 6).
-- The Spark job holds no aggregation state: the scoreboards live here, so this change
-- leaves the job's checkpoint untouched. In one transaction, this file:
--   1. creates scoreboard_5min;
--   2. defines scoreboard_5min_expected, the same counts computed straight from raw_events,
--      used to rebuild the history and to prove the table afterwards;
--   3. adds a statement trigger on raw_events: after each insert, it adds exactly the rows
--      that insert stored (the transition table), so a duplicate that was skipped adds nothing
--      and a replayed batch, which inserts nothing, adds nothing;
--   4. rebuilds the table from raw_events. tools/run_all.py applies this file on every start,
--      before the job starts, so no batch can run during the rebuild; the share lock on
--      raw_events also refuses any writer that might still be connected.
-- Windows start at 5-minute boundaries in UTC (date_bin from 2000-01-01 00:00 UTC).

begin;

create table if not exists scoreboard_5min (
    window_start    timestamptz not null,
    category        text not null,
    views           bigint not null default 0,
    cart_adds       bigint not null default 0,
    purchases       bigint not null default 0,
    purchase_value  numeric(14, 2) not null default 0,
    late_events     bigint not null default 0,
    updated_at      timestamptz not null,
    primary key (window_start, category)
);

create or replace view scoreboard_5min_expected as
select date_bin('5 minutes', event_time, timestamptz '2000-01-01 00:00:00+00') as window_start,
       category,
       count(*) filter (where kind = 'view') as views,
       count(*) filter (where kind = 'cart') as cart_adds,
       count(*) filter (where kind = 'purchase') as purchases,
       coalesce(sum(quantity * unit_price_ghs) filter (where kind = 'purchase'), 0)::numeric(14, 2)
           as purchase_value,
       count(*) filter (where is_late) as late_events
from raw_events
group by 1, 2;

create or replace function scoreboard_5min_add() returns trigger
language plpgsql as $$
begin
    insert into scoreboard_5min as sb (window_start, category, views, cart_adds, purchases,
                                       purchase_value, late_events, updated_at)
    select date_bin('5 minutes', n.event_time, timestamptz '2000-01-01 00:00:00+00'), n.category,
           count(*) filter (where n.kind = 'view'),
           count(*) filter (where n.kind = 'cart'),
           count(*) filter (where n.kind = 'purchase'),
           coalesce(sum(n.quantity * n.unit_price_ghs) filter (where n.kind = 'purchase'), 0),
           count(*) filter (where n.is_late),
           clock_timestamp()
    from inserted_rows n
    group by 1, 2
    on conflict (window_start, category) do update set
        views = sb.views + excluded.views,
        cart_adds = sb.cart_adds + excluded.cart_adds,
        purchases = sb.purchases + excluded.purchases,
        purchase_value = sb.purchase_value + excluded.purchase_value,
        late_events = sb.late_events + excluded.late_events,
        updated_at = excluded.updated_at;
    return null;
end $$;

create or replace trigger raw_events_add_to_scoreboard_5min
    after insert on raw_events
    referencing new table as inserted_rows
    for each statement execute function scoreboard_5min_add();

lock table raw_events in share mode;
truncate scoreboard_5min;
insert into scoreboard_5min (window_start, category, views, cart_adds, purchases, purchase_value,
                             late_events, updated_at)
select window_start, category, views, cart_adds, purchases, purchase_value, late_events, clock_timestamp()
from scoreboard_5min_expected;

commit;
