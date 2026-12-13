-- +goose up
create table etl.state (
    change_id bigint not null,
    watermark bigint not null
);

insert into etl.state (change_id, watermark)
select greatest(
    (select max(change_id) from oltp.categories),
    (select max(change_id) from oltp.products),
    (select max(change_id) from oltp.suppliers),
    (select max(change_id) from oltp.warehouses),
    (select max(change_id) from oltp.stock_documents),
    (select max(change_id) from oltp.stock_document_items),
    (select max(change_id) from oltp.stock_balances), 0
), coalesce((select max(max_change_id) from etl.batches where status = 'success'), 0);

alter table etl.batches add column staging_batch_id bigint references etl.batches;
