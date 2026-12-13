-- +goose up
create schema oltp;

create table oltp.categories (
    category_id bigserial primary key,
    name text not null,
    created_at timestamptz not null default now(),
    modified_at timestamptz not null default now(),
    change_id bigint not null
);

create table oltp.products (
    product_id bigserial primary key,
    category_id bigint not null references oltp.categories,
    name text not null,
    created_at timestamptz not null default now(),
    modified_at timestamptz not null default now(),
    change_id bigint not null
);

create table oltp.suppliers (
    supplier_id bigserial primary key,
    name text not null,
    created_at timestamptz not null default now(),
    modified_at timestamptz not null default now(),
    change_id bigint not null
);

create table oltp.warehouses (
    warehouse_id bigserial primary key,
    name text not null,
    created_at timestamptz not null default now(),
    modified_at timestamptz not null default now(),
    change_id bigint not null
);

create table oltp.stock_documents (
    document_id bigserial primary key,
    document_number text not null unique,
    kind text not null,
    operation_at timestamptz not null,
    supplier_id bigint references oltp.suppliers,
    source_warehouse_id bigint references oltp.warehouses,
    destination_warehouse_id bigint references oltp.warehouses,
    created_at timestamptz not null default now(),
    modified_at timestamptz not null default now(),
    change_id bigint not null
);

create table oltp.stock_document_items (
    item_id bigserial primary key,
    document_id bigint not null references oltp.stock_documents,
    product_id bigint not null references oltp.products,
    quantity integer not null check (quantity > 0),
    unit_price numeric(14, 2),
    created_at timestamptz not null default now(),
    modified_at timestamptz not null default now(),
    change_id bigint not null
);

create table oltp.stock_balances (
    warehouse_id bigint not null references oltp.warehouses,
    product_id bigint not null references oltp.products,
    quantity bigint not null check (quantity >= 0),
    created_at timestamptz not null default now(),
    modified_at timestamptz not null default now(),
    change_id bigint not null,
    primary key (warehouse_id, product_id)
);

create view oltp.v_stock_movements as
select i.item_id as movement_id,
       d.document_id, d.document_number, d.kind, d.operation_at,
       d.supplier_id, d.source_warehouse_id, d.destination_warehouse_id,
       i.product_id, i.quantity, i.unit_price,
       greatest(d.modified_at, i.modified_at) as source_modified_at,
       greatest(d.change_id, i.change_id) as change_id
from oltp.stock_documents d
join oltp.stock_document_items i on i.document_id = d.document_id;

create index on oltp.categories (change_id);
create index on oltp.products (change_id);
create index on oltp.suppliers (change_id);
create index on oltp.warehouses (change_id);
create index on oltp.stock_documents (change_id);
create index on oltp.stock_document_items (change_id);
create index on oltp.stock_document_items (document_id);
