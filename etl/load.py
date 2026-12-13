import os
from collections import defaultdict, namedtuple
from datetime import UTC
from decimal import Decimal

import clickhouse_connect


Product = namedtuple("Product", "product_key product_id name category_id category_name valid_from valid_to")


def connect_clickhouse(database="dwh"):
    return clickhouse_connect.get_client(
        host="localhost", port=int(os.getenv("WAREHOUSE_CH_PORT", "8123")),
        username="warehouse", password="warehouse", database=database
    )


# Готовит измерения для загрузки и сохраняет историю версий товаров.
def prepare_dimensions(cur, ch, batch_id):
    versions = defaultdict(list)
    categories = {}
    last_key = 0
    for data in ch.query("select * from dim_product order by valid_from", tz_mode="aware").result_rows:
        product = Product(*data)
        versions[product.product_id].append(product)
        categories[product.category_id] = product.category_name
        last_key = max(last_key, product.product_key)

    rows = cur.execute("""
        select entity, source_id, name, category_id, created_at, source_modified_at
        from stg.catalog where batch_id = %s and error_code is null
        order by entity, source_id
    """, (batch_id,)).fetchall()

    products = {}
    changes = {"dim_supplier": {}, "dim_warehouse": {}}
    for row in rows:
        name = row.name.strip()
        if row.entity == "categories":
            categories[row.source_id] = name
            for product_id, history in versions.items():
                current = history[-1]
                if current.category_id == row.source_id:
                    products[product_id] = (current.name, row.source_id, row.source_modified_at)
        elif row.entity == "products":
            start = row.source_modified_at if row.source_id in versions else row.created_at
            products[row.source_id] = (name, row.category_id, start)
        elif row.entity == "suppliers":
            changes["dim_supplier"][row.source_id] = name
        elif row.entity == "warehouses":
            changes["dim_warehouse"][row.source_id] = name

    dimensions = {}
    for table, updates in changes.items():
        if updates:
            existing = dict(ch.query(f"select * from {table}").result_rows)
            existing.update(updates)
            dimensions[table] = list(existing.items())

    for product_id, (name, category_id, start) in products.items():
        history = versions[product_id]
        category = categories[category_id]
        if history:
            current = history[-1]
            if (current.name, current.category_id, current.category_name) == (name, category_id, category):
                continue
            if start < current.valid_from:
                raise ValueError(f"Дата изменения товара {product_id} раньше начала текущей версии")
            if start == current.valid_from:
                history[-1] = Product(current.product_key, product_id, name, category_id, category, start, None)
                continue
            history[-1] = current._replace(valid_to=start)
        last_key += 1
        history.append(Product(last_key, product_id, name, category_id, category, start, None))
    if products:
        dimensions["dim_product"] = [p for history in versions.values() for p in history]
    return versions, dimensions


# Находит ключ версии товара, действовавшей на момент движения.
def product_key(versions, row):
    for product in reversed(versions[row.product_id]):
        if product.valid_from <= row.operation_at:
            return product.product_key
    raise ValueError(f"Нет версии товара для движения {row.source_id}")


# Рассчитывает суммы и загружает прошедшие проверку движения в ClickHouse.
def load_movements(cur, ch, batch_id, table, versions):
    with cur.connection.transaction(), cur.connection.cursor(name="facts") as source:
        source.execute("""
            select source_id, product_id, supplier_id, source_warehouse_id, destination_warehouse_id,
                   operation_at, kind, quantity, unit_price
            from stg.movements where batch_id = %s and error_code is null
        """, (batch_id,))
        while rows := source.fetchmany(10_000):
            facts = []
            for row in rows:
                kind = row.kind.strip().upper()
                amount = Decimal("0.00") if kind == "TRANSFER" else row.quantity * row.unit_price
                facts.append((
                    row.source_id, product_key(versions, row), row.supplier_id,
                    row.source_warehouse_id, row.destination_warehouse_id,
                    row.operation_at.astimezone(UTC), kind, row.quantity, row.unit_price, amount
                ))
            ch.insert(table, facts)


# Проверяет уникальность фактов и сверяет количество и суммы со staging.
def check_movements(cur, ch, batch, tables):
    expected = cur.execute("""
        select kind, count(*), coalesce(sum(quantity * unit_price), 0) as amount
        from stg.movements where batch_id = %s and error_code is null
        group by kind order by kind
    """, (batch.staging_batch_id or batch.batch_id,)).fetchall()
    facts = tables["fact_movements"]
    products = tables.get("dim_product", "dim_product")
    warehouses = tables.get("dim_warehouse", "dim_warehouse")
    suppliers = tables.get("dim_supplier", "dim_supplier")
    total, unique = ch.query(f"select count(), count(distinct movement_id) from {facts}").first_row
    if total != unique or total + batch.rows_rejected != batch.rows_read:
        raise ValueError("В фактах есть дубли или не совпало число движений")

    actual = ch.query(f"""
        select kind, count(), sum(amount)
        from {facts} f join {products} p on f.product_key = p.product_key
        where f.operation_at >= p.valid_from and (p.valid_to is null or f.operation_at < p.valid_to)
          and (supplier_id is null or supplier_id in (select supplier_id from {suppliers}))
          and (source_warehouse_id is null or source_warehouse_id in (select warehouse_id from {warehouses}))
          and (destination_warehouse_id is null or destination_warehouse_id in (select warehouse_id from {warehouses}))
        group by kind order by kind
    """).result_rows
    if expected != actual:
        raise ValueError(f"Ошибка сверки движений и измерений. PostgreSQL {expected}, ClickHouse {actual}")
    details = "Изменения партии сверены с ClickHouse\n"
    for kind, count, amount in actual:
        details += f"{kind:12} {count:6} движений на сумму {amount:.2f}\n"
    details += f"Уникальных движений в партии — {unique}, сумма — {sum(row.amount for row in expected):.2f}\n"
    return total, details


# Пересобирает затронутые месяцы с учётом изменений движений и версий товаров.
def prepare_partitions(ch, facts, products):
    if products:
        ch.command(f"""
            insert into {facts}
            select f.* replace (p.product_key as product_key)
            from fact_movements f
            join {products} old on f.product_key = old.product_key
            join {products} p on p.product_id = old.product_id
            where f.operation_at >= old.valid_to and f.operation_at >= p.valid_from
              and (p.valid_to is null or f.operation_at < p.valid_to)
              and f.movement_id not in (select movement_id from {facts})
        """)

    months = ch.query(f"""
        select toYYYYMM(operation_at) from {facts}
        union distinct
        select toYYYYMM(operation_at) from fact_movements
        where movement_id in (select movement_id from {facts})
    """).result_rows
    months = sorted(row[0] for row in months)
    if months:
        ch.command(f"""
            insert into {facts}
            select * from fact_movements
            where toYYYYMM(operation_at) in ({", ".join(map(str, months))})
              and movement_id not in (select movement_id from {facts})
        """)
    return months


# Загружает измерения и заменяет все факты или только изменённые месяцы.
def load(cur, batch):
    with connect_clickhouse() as ch:
        source = batch.staging_batch_id or batch.batch_id
        versions, dimensions = prepare_dimensions(cur, ch, source)
        tables = {}
        try:
            for name in [*dimensions, "fact_movements"]:
                new = f"{name}_batch_{batch.batch_id}"
                ch.command(f"create table {new} as {name}")
                tables[name] = new
                if name in dimensions:
                    ch.insert(new, dimensions[name])
                    if ch.command(f"select count() from {new}") != len(dimensions[name]):
                        raise ValueError(f"Не совпало число строк в {name}")

            facts = tables["fact_movements"]
            load_movements(cur, ch, source, facts, versions)
            loaded, details = check_movements(cur, ch, batch, tables)
            initial = batch.min_change_id == 1
            months = [] if initial else prepare_partitions(ch, facts, tables.get("dim_product"))

            for name in dimensions:
                ch.command(f"exchange tables {name} and {tables[name]}")
            if initial:
                ch.command(f"exchange tables fact_movements and {facts}")
            else:
                for month in months:
                    ch.command(f"alter table fact_movements replace partition {month} from {facts}")
                if months:
                    details += f"Обновлены месяцы — {', '.join(map(str, months))}\n"
            return loaded, sum(len(rows) for rows in dimensions.values()), details
        finally:
            for new in tables.values():
                ch.command(f"drop table {new}")
