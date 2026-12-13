-- 1. Рейтинг товаров по количеству единиц
-- explain analyze
select dense_rank() over (order by sum(m.quantity) desc) as place,
       p.product_id, argMax(p.name, m.operation_at) as product,
       count(*) as movements, sum(m.quantity) as units
from dwh.fact_movements m
join dwh.dim_product p using (product_key)
group by p.product_id
order by place, p.product_id
limit 10;

-- 2. Оборот по складам и категориям
-- explain analyze
select w.warehouse_id, w.name as warehouse, p.category_id, p.category_name as category,
       sum(m.amount) as turnover
from dwh.fact_movements m
join dwh.dim_product p using (product_key)
join dwh.dim_warehouse w on w.warehouse_id = coalesce(m.source_warehouse_id, m.destination_warehouse_id)
where m.kind in ('RECEIPT', 'SHIPMENT')
group by w.warehouse_id, w.name, p.category_id, p.category_name
order by w.warehouse_id, p.category_id;

-- 3. Максимальные остатки на конец дня
-- explain analyze
with daily as (
    select toDate(m.operation_at) as day, warehouse_id, p.product_id,
           sum(delta) as net_change
    from dwh.fact_movements m
    join dwh.dim_product p using (product_key)
    array join [m.source_warehouse_id, m.destination_warehouse_id] as warehouse_id,
               [-toInt64(m.quantity), toInt64(m.quantity)] as delta
    where warehouse_id is not null
    group by day, warehouse_id, p.product_id
), balances as (
    select warehouse_id, product_id,
           sum(net_change) over (partition by warehouse_id, product_id order by day) as closing_qty
    from daily
)
select warehouse_id, product_id, max(closing_qty) as peak_qty
from balances
group by warehouse_id, product_id
order by peak_qty desc, warehouse_id, product_id
limit 10;
