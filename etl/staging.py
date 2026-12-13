import json
from datetime import datetime


def parse_date(value):
    try:
        return datetime.fromisoformat(value)
    except (ValueError, TypeError):
        return None


# Сохраняет строки в staging и копирует ошибочные записи в карантин.
def save_rows(cur, batch_id, copy_sql, checked):
    rejected = []
    with cur.copy(copy_sql) as copy:
        for row, error in checked:
            code, reason = error or (None, None)
            copy.write_row((batch_id, *row, code))
            if error:
                entity = getattr(row, "entity", "movements")
                raw = json.dumps(row._asdict(), default=str, ensure_ascii=False)
                rejected.append((batch_id, entity, row.source_id, code, reason, raw))
    if rejected:
        cur.executemany("""
            insert into quarantine.rejected_rows (batch_id, entity, source_id, error_code, reason, raw_data)
            values (%s, %s, %s, %s, %s, %s::jsonb)
        """, rejected)
    return len(rejected)


# Подгружает из OLTP недостающие данные для проверки ссылок.
def add_references(cur, catalog, entity, key, ids, watermark):
    missing = {i for i in ids if i is not None and (entity, i) not in catalog}
    if missing:
        rows = cur.execute(f"""
            select {key}, created_at::text from oltp.{entity}
            where {key} = any(%s) and change_id <= %s
        """, (list(missing), watermark)).fetchall()
        for source_id, created in rows:
            catalog[entity, source_id] = parse_date(created)


# Проверяет справочники и сохраняет их в staging.
def stage_catalog(cur, batch_id, now, watermark, high):
    rows = cur.execute("""
        select * from (
            select 'categories' as entity, category_id as source_id, name, null::bigint as category_id,
                   created_at::text, modified_at::text as source_modified_at, change_id from oltp.categories
            union all
            select 'products', product_id, name, category_id, created_at::text, modified_at::text, change_id from oltp.products
            union all
            select 'suppliers', supplier_id, name, null, created_at::text, modified_at::text, change_id from oltp.suppliers
            union all
            select 'warehouses', warehouse_id, name, null, created_at::text, modified_at::text, change_id from oltp.warehouses
        ) catalog
        where change_id > %s and change_id <= %s
        order by entity, source_id
    """, (watermark, high)).fetchall()

    catalog = {}
    if watermark:
        add_references(cur, catalog, "categories", "category_id", (r.category_id for r in rows), watermark)
    checked = []
    previous = None
    for row in rows:
        key = (row.entity, row.source_id)
        created = parse_date(row.created_at)
        modified = parse_date(row.source_modified_at)
        error = None
        if None in (row.source_id, row.change_id, row.created_at, row.source_modified_at) or not (row.name or "").strip():
            error = "missing", "Не заполнено обязательное поле"
        elif not created or not modified or not created <= modified <= now:
            error = "catalog_date", "Неверные даты создания или изменения"
        elif key == previous:
            error = "duplicate", "Повторный идентификатор в справочнике"
        elif row.entity == "products" and ("categories", row.category_id) not in catalog:
            error = "category", "Не найдена категория товара"
        else:
            catalog[key] = created
        previous = key
        checked.append((row, error))

    rejected = save_rows(cur, batch_id, """
        copy stg.catalog (batch_id, entity, source_id, name, category_id, created_at,
                          source_modified_at, change_id, error_code) from stdin
    """, checked)
    return catalog, len(rows), rejected


# Проверяет движение и возвращает код и причину первой ошибки.
def check_movement(row, catalog, previous, now):
    required = (row.source_id, row.document_id, row.kind, row.operation_at, row.product_id,
                row.quantity, row.source_modified_at, row.change_id)
    if None in required or not (row.document_number or "").strip():
        return "missing", "Не заполнено обязательное поле"
    if row.source_id == previous:
        return "duplicate", "Повторный идентификатор движения"
    if row.quantity <= 0:
        return "quantity", "Количество должно быть положительным"
    if row.kind not in ("RECEIPT", "SHIPMENT", "TRANSFER"):
        return "kind", "Неизвестный тип движения"
    price = row.unit_price
    if row.kind == "TRANSFER":
        if price is not None:
            return "price", "У перемещения не должно быть цены"
    elif price is None or not price.is_finite() or price <= 0:
        return "price", "Для поступления и отгрузки нужна положительная цена"

    created = catalog.get(("products", row.product_id))
    if created is None:
        return "product", "Не найден товар"
    modified = parse_date(row.source_modified_at)
    if not modified or modified > now:
        return "modified", "Некорректная дата изменения движения"
    operation = parse_date(row.operation_at)
    if not operation or not created <= operation <= now:
        return "date", "Дата движения вне периода от создания товара до извлечения"

    src, dst, supplier = row.source_warehouse_id, row.destination_warehouse_id, row.supplier_id
    if supplier is not None and ("suppliers", supplier) not in catalog:
        return "supplier", "Не найден поставщик"
    for warehouse in (src, dst):
        if warehouse is not None and ("warehouses", warehouse) not in catalog:
            return "warehouse", "Не найден склад"
    if row.kind == "RECEIPT" and (supplier is None or src is not None or dst is None):
        return "receipt", "Для поступления нужны только поставщик и склад назначения"
    if row.kind == "SHIPMENT" and (supplier is not None or src is None or dst is not None):
        return "shipment", "Для отгрузки нужен только склад отправления"
    if row.kind == "TRANSFER" and (supplier is not None or src is None or dst is None or src == dst):
        return "transfer", "Для перемещения нужны два разных склада без поставщика"


# Читает движения порциями, проверяет их и записывает в staging.
def stage_movements(cur, batch_id, catalog, now, watermark, high):
    total = rejected = 0
    previous = None
    changes = """
        join (
            select item_id as movement_id from oltp.stock_document_items
            where change_id > %s and change_id <= %s
            union
            select i.item_id from oltp.stock_documents d
            join oltp.stock_document_items i using (document_id)
            where d.change_id > %s and d.change_id <= %s
        ) changed using (movement_id)
    """ if watermark else ""
    with cur.connection.cursor(name="movements") as source:
        source.execute(f"""
            select movement_id as source_id, document_id, document_number, kind, operation_at::text,
                   supplier_id, source_warehouse_id, destination_warehouse_id, product_id, quantity,
                   unit_price, source_modified_at::text, change_id
            from oltp.v_stock_movements {changes} order by movement_id
        """, (watermark, high, watermark, high) if watermark else None)
        while rows := source.fetchmany(10_000):
            if watermark:
                add_references(cur, catalog, "products", "product_id", (r.product_id for r in rows), watermark)
                add_references(cur, catalog, "suppliers", "supplier_id", (r.supplier_id for r in rows), watermark)
                warehouses = (w for r in rows for w in (r.source_warehouse_id, r.destination_warehouse_id))
                add_references(cur, catalog, "warehouses", "warehouse_id", warehouses, watermark)
            checked = []
            for row in rows:
                checked.append((row, check_movement(row, catalog, previous, now)))
                previous = row.source_id
            rejected += save_rows(cur, batch_id, """
                copy stg.movements (batch_id, source_id, document_id, document_number, kind, operation_at,
                    supplier_id, source_warehouse_id, destination_warehouse_id, product_id, quantity,
                    unit_price, source_modified_at, change_id, error_code) from stdin
            """, checked)
            total += len(rows)
    return total, rejected


# Удаляет из staging данные завершённых партий старше 30 дней.
def cleanup(cur):
    for table in ("catalog", "movements"):
        cur.execute(f"""
            delete from stg.{table} s using etl.batches b
            where s.batch_id = coalesce(b.staging_batch_id, b.batch_id) and b.status in ('staged', 'success')
                and b.finished_at < now() - interval '30 days'
        """)


# Готовит партию и возвращает число прочитанных и отклонённых строк.
def stage(cur, batch_id, watermark, high):
    now = cur.execute("select now()").fetchone()[0]
    catalog, catalog_read, catalog_bad = stage_catalog(cur, batch_id, now, watermark, high)
    rows_read, rows_bad = stage_movements(cur, batch_id, catalog, now, watermark, high)
    return rows_read, rows_bad, catalog_read, catalog_bad
