-- 01. Активность товаров
select dense_rank() over (order by count() desc) as place,
       p.product_id, argMax(p.name, f.operation_at) as product,
       count() as movements, sum(f.quantity) as units
from dwh.fact_movements f
join dwh.dim_product p using (product_key)
group by p.product_id
order by place, p.product_id
limit 10;

-- 02. Минимальный оборот
with (select max(day) from mart.daily_stock) as report_day
select report_day, p.product_id, p.name,
       coalesce(t.receipt_amount, 0) + coalesce(t.shipment_amount, 0) as turnover
from dwh.dim_product p
left join mart.daily_turnover t
    on t.product_id = p.product_id and t.warehouse_id = 1 and t.day = report_day
where p.valid_to is null
order by turnover, p.product_id
limit 5 by (turnover = 0);

-- 03. Поступления и отгрузки по месяцам
with monthly as (
    select toStartOfMonth(day) as month, sum(receipt_qty) as received, sum(shipment_qty) as shipped
    from mart.daily_turnover
    group by month
    order by month with fill step interval 1 month
)
select month, received, received - lag(toNullable(received)) over w as receipt_change,
       shipped, shipped - lag(toNullable(shipped)) over w as shipment_change
from monthly
window w as (order by month)
order by month;

-- 04. Сезонность оборота
with daily as (
    select day, sum(receipt_amount + shipment_amount) as turnover
    from mart.daily_turnover
    group by day
    order by day with fill
)
select toMonth(day) as month_no, count() as days, round(avg(turnover), 2) as avg_daily_turnover
from daily
group by month_no
order by month_no;

-- 05. Средний объём движения
select kind, count() as movements, sum(quantity) as units, round(avg(quantity), 2) as avg_units
from dwh.fact_movements
group by kind
order by kind;

-- 06. Изменение закупочной цены
with prices as (
    select toStartOfMonth(day) as month,
           round(cast(sumIf(receipt_amount, product_id = 1) as decimal(38, 4))
                 / nullif(sumIf(receipt_qty, product_id = 1), 0), 2) as price
    from mart.daily_turnover
    group by month
    order by month with fill step interval 1 month
)
select month, price, price - lag(price) over (order by month) as price_change
from prices
order by month;

-- 07. Рейтинг поставщиков
select rank() over (order by sum(f.amount) desc) as place,
       s.supplier_id, s.name, count() as receipt_lines,
       sum(f.quantity) as units, sum(f.amount) as receipt_amount
from dwh.fact_movements f
join dwh.dim_supplier s on s.supplier_id = f.supplier_id
where f.kind = 'RECEIPT'
group by s.supplier_id, s.name
order by place, s.supplier_id;

-- 08. Остаток на конец месяца
with monthly as (
    select max(day) as as_of, sum(net_change) as change_qty
    from mart.daily_stock
    where warehouse_id = 1 and product_id = 1
    group by toStartOfMonth(day)
)
select as_of, change_qty, sum(change_qty) over (order by as_of) as closing_qty
from monthly
order by as_of;

-- 09. Риск дефицита
with (select max(day) from mart.daily_stock) as last_day,
weekly as (
    select day, warehouse_id, product_id, closing_qty,
           avg(outgoing_qty) over (partition by warehouse_id, product_id) as daily_out
    from mart.daily_stock
    where day between last_day - 6 and last_day
)
select day, warehouse_id, product_id, closing_qty, round(daily_out, 2) as avg_daily_out,
       round(closing_qty / nullif(daily_out, 0), 2) as days_left,
       if(closing_qty < 7 * daily_out, 'да', 'нет') as shortage_risk
from weekly
where day = last_day and daily_out > 0
order by days_left, warehouse_id, product_id
limit 10;

-- 10. Оборот складов по годам
select w.warehouse_id, w.name,
       sumIf(t.receipt_amount + t.shipment_amount, toYear(t.day) = 2024) as turnover_2024,
       sumIf(t.receipt_amount + t.shipment_amount, toYear(t.day) = 2025) as turnover_2025,
       turnover_2025 - turnover_2024 as difference,
       round(100 * toFloat64(difference) / nullif(toFloat64(turnover_2024), 0), 2) as change_pct
from dwh.dim_warehouse w
left join mart.daily_turnover t using (warehouse_id)
group by w.warehouse_id, w.name
order by w.warehouse_id;
