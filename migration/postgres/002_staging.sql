-- +goose up
create schema etl;
create schema stg;
create schema quarantine;

create table etl.batches (
    batch_id bigserial primary key,
    started_at timestamptz not null default now(),
    finished_at timestamptz,
    status text not null default 'running',
    rows_read bigint not null default 0,
    rows_loaded bigint not null default 0,
    rows_rejected bigint not null default 0,
    catalog_read bigint not null default 0,
    catalog_rejected bigint not null default 0,
    error_message text
);

create table stg.catalog (
    row_id bigserial primary key,
    batch_id bigint not null references etl.batches,
    entity text not null,
    source_id bigint,
    name text,
    category_id bigint,
    created_at timestamptz,
    source_modified_at timestamptz,
    change_id bigint,
    extracted_at timestamptz not null default now(),
    error_code text
);

create table stg.movements (
    row_id bigserial primary key,
    batch_id bigint not null references etl.batches,
    source_id bigint,
    document_id bigint,
    document_number text,
    kind text,
    operation_at timestamptz,
    supplier_id bigint,
    source_warehouse_id bigint,
    destination_warehouse_id bigint,
    product_id bigint,
    quantity integer,
    unit_price numeric(14, 2),
    source_modified_at timestamptz,
    change_id bigint,
    extracted_at timestamptz not null default now(),
    error_code text
);

create table quarantine.rejected_rows (
    batch_id bigint not null references etl.batches,
    entity text not null,
    source_id bigint,
    error_code text not null,
    reason text not null,
    raw_data jsonb not null
);

create index on stg.catalog (batch_id, entity, source_id);
create index on stg.movements (batch_id, source_id);
create index on quarantine.rejected_rows (batch_id);
