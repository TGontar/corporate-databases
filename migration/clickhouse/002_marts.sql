-- +goose no transaction
-- +goose up
create database if not exists mart;

create table if not exists mart.daily_turnover (
    day Date,
    warehouse_id UInt64,
    product_id UInt64,
    receipt_qty Int64,
    shipment_qty Int64,
    transfer_in_qty Int64,
    transfer_out_qty Int64,
    receipt_amount decimal(38, 2),
    shipment_amount decimal(38, 2),
    avg_price Nullable(decimal(14, 2)),
    operation_count UInt64
)
engine = MergeTree
order by (warehouse_id, product_id, day);

create table if not exists mart.daily_stock (
    day Date,
    warehouse_id UInt64,
    product_id UInt64,
    opening_qty Int64,
    incoming_qty Int64,
    outgoing_qty Int64,
    net_change Int64,
    closing_qty Int64,
    avg_daily_out_7d Float64,
    days_left Nullable(Float64)
)
engine = MergeTree
order by (warehouse_id, product_id, day);
