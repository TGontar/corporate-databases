-- +goose no transaction
-- +goose up
create table if not exists dwh.dim_product (
    product_key UInt64,
    product_id UInt64,
    name String,
    category_id UInt64,
    category_name String,
    valid_from datetime64(6, 'UTC'),
    valid_to Nullable(datetime64(6, 'UTC'))
)
engine = MergeTree
order by (product_id, valid_from);

create table if not exists dwh.dim_supplier (
    supplier_id UInt64,
    name String
)
engine = MergeTree
order by supplier_id;

create table if not exists dwh.dim_warehouse (
    warehouse_id UInt64,
    name String
)
engine = MergeTree
order by warehouse_id;

create table if not exists dwh.fact_movements (
    movement_id UInt64,
    product_key UInt64,
    supplier_id Nullable(UInt64),
    source_warehouse_id Nullable(UInt64),
    destination_warehouse_id Nullable(UInt64),
    operation_at datetime64(6, 'UTC'),
    kind LowCardinality(String),
    quantity UInt32,
    unit_price Nullable(decimal(14, 2)),
    amount decimal(24, 2)
)
engine = MergeTree
partition by toYYYYMM(operation_at)
order by (
    toDate(operation_at),
    product_key,
    coalesce(source_warehouse_id, 0),
    coalesce(destination_warehouse_id, 0),
    movement_id
);
