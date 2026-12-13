from load import connect_clickhouse


# Считает дневной оборот каждого товара по складам.
def fill_turnover(ch, turnover):
    ch.command(f"""
        insert into {turnover}
        select cast(operation_at as Date) as day, warehouse_id, product_id,
               sum(if(kind = 'RECEIPT', quantity, 0)) as receipt_qty,
               sum(if(kind = 'SHIPMENT', quantity, 0)) as shipment_qty,
               sum(if(kind = 'TRANSFER' and warehouse_id = destination_warehouse_id, quantity, 0)) as transfer_in_qty,
               sum(if(kind = 'TRANSFER' and warehouse_id = source_warehouse_id, quantity, 0)) as transfer_out_qty,
               sum(if(kind = 'RECEIPT', amount, 0)) as receipt_amount,
               sum(if(kind = 'SHIPMENT', amount, 0)) as shipment_amount,
               round(cast(receipt_amount + shipment_amount as decimal(38, 4))
                     / nullif(receipt_qty + shipment_qty, 0), 2) as avg_price,
               count() as operation_count
        from dwh.fact_movements
        join dwh.dim_product using (product_key)
        array join [source_warehouse_id, destination_warehouse_id] as warehouse_id
        where warehouse_id is not null
        group by day, warehouse_id, product_id
    """)


# Рассчитывает ежедневные остатки и запас в днях по расходу за неделю.
def fill_stock(ch, turnover, stock):
    ch.command(f"""
        insert into {stock}
        with calendar as (
            select first_day + n as day
            from (select min(day) as first_day, max(day) as last_day from {turnover} having count() > 0)
            array join range(last_day - first_day + 1) as n
        ), products as (
            select product_id, min(cast(valid_from as Date)) as created
            from dwh.dim_product group by product_id
        ), daily as (
            select day, warehouse_id, product_id,
                   coalesce(receipt_qty + transfer_in_qty, 0) as incoming_qty,
                   coalesce(shipment_qty + transfer_out_qty, 0) as outgoing_qty,
                   incoming_qty - outgoing_qty as net_change
            from calendar
            cross join dwh.dim_warehouse
            cross join products
            left join {turnover} using (day, warehouse_id, product_id)
            where day >= created
        ), balances as (
            select *,
                   sum(net_change) over (partition by warehouse_id, product_id order by day) as closing_qty,
                   avg(outgoing_qty) over (partition by warehouse_id, product_id order by day
                                           rows between 6 preceding and current row) as daily_out
            from daily
        )
        select day, warehouse_id, product_id, closing_qty - net_change as opening_qty,
               incoming_qty, outgoing_qty, net_change, closing_qty, round(daily_out, 2),
               round(closing_qty / nullif(daily_out, 0), 2) as days_left
        from balances
    """)


# Сверяет оборот с фактами, проверяет дневной баланс и конечные остатки.
def check_marts(cur, ch, turnover, stock, high):
    amount, transferred = ch.query("""
        select sum(amount), sum(if(kind = 'TRANSFER', quantity, 0)) from dwh.fact_movements
    """).first_row
    turnover_rows, total, moved_in, moved_out = ch.query(f"""
        select count(), sum(receipt_amount + shipment_amount), sum(transfer_in_qty), sum(transfer_out_qty)
        from {turnover}
    """).first_row
    if not turnover_rows or total != amount or moved_in != transferred or moved_out != transferred:
        raise ValueError("Оборот или перемещения не совпали с фактами ClickHouse")

    stock_rows, errors = ch.query(f"""
        select count(), sum(if(opening_qty != previous_qty or
                               closing_qty != opening_qty + incoming_qty - outgoing_qty, 1, 0))
        from (
            select *, lag(closing_qty) over (partition by warehouse_id, product_id order by day) as previous_qty
            from {stock}
        )
    """).first_row
    if not stock_rows or errors:
        raise ValueError("Нарушен баланс остатков по дням")

    expected = cur.execute("""
        select warehouse_id, product_id, quantity from oltp.stock_balances
        where quantity <> 0 order by warehouse_id, product_id
    """).fetchall()
    actual = ch.query(f"""
        select warehouse_id, product_id, closing_qty from {stock}
        where day = (select max(day) from {stock}) and closing_qty <> 0
        order by warehouse_id, product_id
    """).result_rows
    current = cur.execute("select change_id from etl.state").fetchone()[0]
    comparison = "Конечные остатки совпали с PostgreSQL"
    if current > high:
        comparison = "В PostgreSQL уже есть новые изменения. Для сверки остатков повтори ETL"
    elif expected != actual:
        raise ValueError("Конечные остатки по складам и товарам не совпали с PostgreSQL")

    return (
        f"mart.daily_turnover — {turnover_rows} строк, оборот {total:.2f}\n"
        f"mart.daily_stock — {stock_rows} строк, на конец периода {sum(row[2] for row in actual)} ед.\n"
        f"Остатки по дням проверены. {comparison}\n"
    )


# Строит обе витрины во временных таблицах и публикует их после сверки.
def build_marts(cur, batch):
    with connect_clickhouse("mart") as ch:
        tables = {}
        try:
            for name in ("daily_turnover", "daily_stock"):
                new = f"{name}_batch_{batch.batch_id}"
                ch.command(f"create table {new} as {name}")
                tables[name] = new

            turnover, stock = tables["daily_turnover"], tables["daily_stock"]
            fill_turnover(ch, turnover)
            fill_stock(ch, turnover, stock)
            details = check_marts(cur, ch, turnover, stock, batch.max_change_id)
            for name, new in tables.items():
                ch.command(f"exchange tables {name} and {new}")
            return details
        finally:
            for new in tables.values():
                ch.command(f"drop table {new}")
