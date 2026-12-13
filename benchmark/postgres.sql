-- 1. Рейтинг товаров по количеству единиц
-- explain analyze
select dense_rank() over (order by sum(m.quantity) desc) as place,
       p.product_id, p.name as product, count(*) as movements, sum(m.quantity) as units
from oltp.v_stock_movements m
join oltp.products p using (product_id)
group by p.product_id, p.name
order by place, p.product_id
limit 10;

-- 2. Оборот по складам и категориям
-- explain analyze
select w.warehouse_id, w.name as warehouse, c.category_id, c.name as category,
       sum(m.quantity * m.unit_price) as turnover
from oltp.v_stock_movements m
join oltp.products p using (product_id)
join oltp.categories c using (category_id)
join oltp.warehouses w on w.warehouse_id = coalesce(m.source_warehouse_id, m.destination_warehouse_id)
where m.kind in ('RECEIPT', 'SHIPMENT')
group by w.warehouse_id, w.name, c.category_id, c.name
order by w.warehouse_id, c.category_id;

-- 3. Максимальные остатки на конец дня
-- explain analyze
with daily as (
    select (m.operation_at at time zone 'UTC')::date as day, warehouse_id, m.product_id,
           sum(delta) as net_change
    from oltp.v_stock_movements m
    cross join lateral (values
        (m.source_warehouse_id, -m.quantity),
        (m.destination_warehouse_id, m.quantity)
    ) as changes(warehouse_id, delta)
    where warehouse_id is not null
    group by day, warehouse_id, m.product_id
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
