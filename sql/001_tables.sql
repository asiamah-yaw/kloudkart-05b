-- Tables of the Kloud Kart streaming pipeline.
-- Names are unqualified: tools/run_all.py creates one schema per run (for
-- example kk_main) and applies this file with search_path set to it, so each
-- experiment has its own tables. Safe to run again: "if not exists" throughout.
-- Nothing here holds a password.

-- One shared list of reasons a row is set aside. The job refuses to start if
-- this list differs from REASONS in jobs/kloudkart/pipeline_config.py.
create table if not exists reason_codes (
    reason      text primary key,
    set_by      text not null check (set_by in ('job', 'database')),
    meaning     text not null
);
insert into reason_codes (reason, set_by, meaning) values
    ('header_mismatch',           'job',      'the file''s header does not list the 12 documented columns in order; every row of the file is set aside'),
    ('malformed_row',             'job',      'fewer than the 12 documented columns'),
    ('bad_event_time',            'job',      'event_time in none of the four valid forms'),
    ('unknown_event_type',        'job',      'event_type blank or a spelling of no known kind'),
    ('purchase_price_unusable',   'job',      'purchase price blank, a written null or a placeholder'),
    ('purchase_quantity_invalid', 'job',      'purchase quantity zero, negative or blank'),
    ('unknown_product',           'database', 'product_id not in product_reference'),
    ('relabelled_copy',           'database', 'same-file twin of another row, under an event_id used before for other content'),
    ('event_id_conflict',         'database', 'event_id used before for other content, with no single copy to blame')
on conflict (reason) do nothing;

-- The 26 products, derived from the profiled feed (sql/002_product_reference.sql).
create table if not exists product_reference (
    product_id   integer primary key,
    category     text not null,
    usual_price  numeric(12, 2) not null
);

-- What the job writes for one micro-batch. Written and emptied inside the same
-- transaction as process_batch, so it is empty between batches.
create table if not exists staging_events (
    stream_id          text not null,
    batch_id           bigint not null,
    line_id            bigint not null,
    file_name          text not null,
    file_landed_at     timestamptz not null,
    is_header          boolean not null,
    raw_line           text not null,
    reason             text,
    event_id           text,
    event_time         timestamptz,
    session_id         text,
    customer_id        text,
    product_id         integer,
    category           text,
    kind               text,
    quantity           integer,
    quantity_invalid   boolean,
    unit_price_ghs     numeric(12, 2),
    price_converted    boolean,
    price_unusable     boolean,
    device             text,
    city               text,
    extra_columns      text,
    content_hash       text,
    event_key          text
);
create index if not exists staging_events_batch on staging_events (stream_id, batch_id);

-- One row per real event, counted once. event_key = md5(event_id | normalised content).
create table if not exists raw_events (
    event_key          text primary key,
    event_id           text not null,
    event_time         timestamptz not null,
    session_id         text,
    customer_id        text,
    product_id         integer not null,
    category           text not null,
    category_corrected boolean not null,
    kind               text not null check (kind in ('view', 'cart', 'purchase')),
    quantity           integer,
    quantity_invalid   boolean not null,
    unit_price_ghs     numeric(12, 2),
    price_converted    boolean not null,
    price_unusable     boolean not null,
    device             text,
    city               text,
    extra_columns      text,
    content_hash       text not null,
    is_late            boolean not null,
    file_name          text not null,
    file_landed_at     timestamptz not null,
    stream_id          text not null,
    batch_id           bigint not null,
    inserted_at        timestamptz not null
);
create index if not exists raw_events_event_id on raw_events (event_id);
create index if not exists raw_events_event_time on raw_events (event_time);

-- Rows set aside, with their reason. A row re-sent later is not set aside twice.
create table if not exists quarantine (
    line_hash       text not null,
    reason          text not null references reason_codes (reason),
    raw_line        text not null,
    event_id        text,
    file_name       text not null,
    file_landed_at  timestamptz not null,
    stream_id       text not null,
    batch_id        bigint not null,
    inserted_at     timestamptz not null,
    primary key (line_hash, reason)
);

-- The live scoreboard: per minute of event time and per category.
create table if not exists scoreboard (
    minute          timestamptz not null,
    category        text not null,
    views           bigint not null default 0,
    cart_adds       bigint not null default 0,
    purchases       bigint not null default 0,
    purchase_value  numeric(14, 2) not null default 0,
    late_events     bigint not null default 0,
    updated_at      timestamptz not null,
    primary key (minute, category)
);

-- One row per processed micro-batch: the guard that makes a replayed batch a no-op.
-- stream_id is written once into each checkpoint folder, so a new checkpoint
-- (batch numbers restarting at 0) never collides with an old one.
create table if not exists batch_log (
    stream_id       text not null,
    batch_id        bigint not null,
    files           integer not null,
    lines_staged    integer not null,
    header_lines    integer not null,
    inserted        integer not null,
    duplicates      integer not null,
    quarantined     integer not null,
    quarantine_repeats integer not null,
    late            integer not null,
    started_at      timestamptz not null,
    committed_at    timestamptz not null,
    primary key (stream_id, batch_id)
);

-- One row per file per batch: landed-to-queryable time and the file's own reconciliation.
create table if not exists batch_files (
    stream_id            text not null,
    batch_id             bigint not null,
    file_name            text not null,
    file_landed_at       timestamptz not null,
    data_lines           integer not null,
    header_lines         integer not null,
    committed_at         timestamptz not null,
    landed_to_queryable  interval generated always as (committed_at - file_landed_at) stored,
    primary key (stream_id, batch_id, file_name),
    foreign key (stream_id, batch_id) references batch_log (stream_id, batch_id)
);
