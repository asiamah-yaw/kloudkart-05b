-- process_batch: moves one staged micro-batch into the analytics tables, all or nothing.
-- Called by the job (jobs/kloudkart/writer.py) inside one transaction per batch, with
-- search_path set to the run's schema. Applied by tools/run_all.py.
--
-- Why it is safe to run twice: batch_log holds (stream_id, batch_id); a batch that
-- is already logged only clears its staging rows and changes nothing else. That is
-- what happens when the job dies after this commit but before Spark records the
-- batch as done, and Spark replays it on restart.
--
-- Why nothing is counted twice: raw_events is keyed on event_key (md5 of event_id
-- and the normalised content), so a re-uploaded or copied row is skipped; the
-- scoreboard is only ever added to from rows this call actually inserted.

create or replace function process_batch(
    p_stream_id     text,
    p_batch_id      bigint,
    p_late_seconds  integer,
    p_started_at    timestamptz
) returns table (inserted integer, duplicates integer, quarantined integer,
                 quarantine_repeats integer, late integer, skipped boolean)
language plpgsql as $$
declare
    v_inserted    integer;
    v_candidates  integer;
    v_quarantined integer;
    v_q_offered   integer;
    v_late        integer;
    v_committed   timestamptz;
begin
    if exists (select 1 from batch_log b where b.stream_id = p_stream_id and b.batch_id = p_batch_id) then
        delete from staging_events s where s.stream_id = p_stream_id and s.batch_id = p_batch_id;
        return query select 0, 0, 0, 0, 0, true;
        return;
    end if;

    -- Rows the job accepted, with the database's own checks still to run.
    create temp table cand on commit drop as
        select s.*, r.category as ref_category, null::text as db_reason
        from staging_events s
        left join product_reference r on r.product_id = s.product_id
        where s.stream_id = p_stream_id and s.batch_id = p_batch_id
          and not s.is_header and s.reason is null;

    -- Temporary tables have no statistics or indexes of their own; without these the
    -- checks below compare every row with every other row.
    create index on cand (event_id);
    create index on cand (file_name, content_hash);
    create index on cand (line_id);
    analyze cand;

    update cand set db_reason = 'unknown_product' where ref_category is null;

    -- An event_id is "reused" when it was used before for other content: in a
    -- committed row, or in a row of an earlier file of this batch (F-06).
    create temp table reused on commit drop as
        select c.line_id
        from cand c
        where c.db_reason is null and (
            exists (select 1 from raw_events e
                    where e.event_id = c.event_id and e.content_hash <> c.content_hash)
            or exists (select 1 from cand o
                       where o.event_id = c.event_id and o.content_hash <> c.content_hash
                         and o.file_name < c.file_name));
    create index on reused (line_id);
    analyze reused;

    -- A reused row with exactly one reused row among its same-file twins (same
    -- content, other event_id) is the relabelled copy; any other reused row is a conflict.
    update cand c set db_reason = case
        when (select count(*) from cand t
              where t.file_name = c.file_name and t.content_hash = c.content_hash
                and t.event_id <> c.event_id) > 0
         and (select count(*) from cand t join reused u on u.line_id = t.line_id
              where t.file_name = c.file_name and t.content_hash = c.content_hash) = 1
        then 'relabelled_copy' else 'event_id_conflict' end
    where c.line_id in (select line_id from reused);

    -- Everything set aside, from the job and from the checks above. A line already
    -- set aside for the same reason (a re-upload) is not set aside again.
    select count(*) into v_q_offered from (
        select 1 from staging_events s
        where s.stream_id = p_stream_id and s.batch_id = p_batch_id
          and not s.is_header and s.reason is not null
        union all
        select 1 from cand c where c.db_reason is not null) offered;
    with q as (
        insert into quarantine (line_hash, reason, raw_line, event_id, file_name, file_landed_at,
                                stream_id, batch_id, inserted_at)
        select md5(x.raw_line), x.why, x.raw_line, x.event_id, x.file_name, x.file_landed_at,
               p_stream_id, p_batch_id, clock_timestamp()
        from (select s.raw_line, s.reason as why, s.event_id, s.file_name, s.file_landed_at
              from staging_events s
              where s.stream_id = p_stream_id and s.batch_id = p_batch_id
                and not s.is_header and s.reason is not null
              union all
              select c.raw_line, c.db_reason, c.event_id, c.file_name, c.file_landed_at
              from cand c where c.db_reason is not null) x
        on conflict (line_hash, reason) do nothing
        returning 1)
    select count(*) into v_quarantined from q;

    -- Accepted rows into raw_events; a key already there is skipped.
    select count(*) into v_candidates from cand c where c.db_reason is null;
    create temp table new_rows on commit drop as select * from raw_events limit 0;
    with ins as (
        insert into raw_events (event_key, event_id, event_time, session_id, customer_id, product_id,
                                category, category_corrected, kind, quantity, quantity_invalid,
                                unit_price_ghs, price_converted, price_unusable, device, city,
                                extra_columns, content_hash, is_late, file_name, file_landed_at,
                                stream_id, batch_id, inserted_at)
        select c.event_key, c.event_id, c.event_time, c.session_id, c.customer_id, c.product_id,
               c.ref_category, c.category is distinct from c.ref_category, c.kind, c.quantity,
               c.quantity_invalid, c.unit_price_ghs, c.price_converted, c.price_unusable, c.device,
               c.city, c.extra_columns, c.content_hash,
               c.file_landed_at - c.event_time > make_interval(secs => p_late_seconds),
               c.file_name, c.file_landed_at, p_stream_id, p_batch_id, clock_timestamp()
        from cand c where c.db_reason is null
        on conflict (event_key) do nothing
        returning *)
    insert into new_rows select * from ins;
    select count(*), count(*) filter (where n.is_late) into v_inserted, v_late from new_rows n;

    -- The scoreboard only ever grows by rows inserted just now.
    insert into scoreboard as sb (minute, category, views, cart_adds, purchases, purchase_value,
                                  late_events, updated_at)
    select date_trunc('minute', n.event_time), n.category,
           count(*) filter (where n.kind = 'view'),
           count(*) filter (where n.kind = 'cart'),
           count(*) filter (where n.kind = 'purchase'),
           coalesce(sum(n.quantity * n.unit_price_ghs) filter (where n.kind = 'purchase'), 0),
           count(*) filter (where n.is_late),
           clock_timestamp()
    from new_rows n
    group by 1, 2
    on conflict (minute, category) do update set
        views = sb.views + excluded.views,
        cart_adds = sb.cart_adds + excluded.cart_adds,
        purchases = sb.purchases + excluded.purchases,
        purchase_value = sb.purchase_value + excluded.purchase_value,
        late_events = sb.late_events + excluded.late_events,
        updated_at = excluded.updated_at;

    v_committed := clock_timestamp();
    insert into batch_log (stream_id, batch_id, files, lines_staged, header_lines, inserted,
                           duplicates, quarantined, quarantine_repeats, late, started_at, committed_at)
    select p_stream_id, p_batch_id, count(distinct s.file_name), count(*),
           count(*) filter (where s.is_header), v_inserted, v_candidates - v_inserted,
           v_quarantined, v_q_offered - v_quarantined, v_late, p_started_at, v_committed
    from staging_events s where s.stream_id = p_stream_id and s.batch_id = p_batch_id;

    insert into batch_files (stream_id, batch_id, file_name, file_landed_at, data_lines,
                             header_lines, committed_at)
    select p_stream_id, p_batch_id, s.file_name, min(s.file_landed_at),
           count(*) filter (where not s.is_header), count(*) filter (where s.is_header), v_committed
    from staging_events s where s.stream_id = p_stream_id and s.batch_id = p_batch_id
    group by s.file_name;

    delete from staging_events s where s.stream_id = p_stream_id and s.batch_id = p_batch_id;
    return query select v_inserted, v_candidates - v_inserted, v_quarantined,
                        v_q_offered - v_quarantined, v_late, false;
end;
$$;
