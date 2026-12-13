import argparse
import os
from datetime import datetime, timedelta, timezone
from random import Random

import psycopg


DATABASE = f"postgresql://warehouse:warehouse@localhost:{os.getenv('WAREHOUSE_PG_PORT', '5432')}/warehouse"
BASE_PRICES = {
    "Ноутбуки": 60000, "Мониторы": 18000, "Планшеты": 25000, "Смартфоны": 30000,
    "Принтеры": 14000, "Роутеры": 4000, "Сканеры": 12000, "Клавиатуры": 2500,
    "Наушники": 3500, "Мыши": 1200,
}


def next_change(cur):
    return cur.execute("update etl.state set change_id = change_id + 1 returning change_id").fetchone()[0]


# Создаёт справочники или обновляет состав и названия товаров.
def fill_catalog(cur, batch, start, change_id):
    if batch == 0:
        cur.executemany("insert into oltp.categories (name, change_id) values (%s, %s)",
                        [(name, change_id) for name in BASE_PRICES])
        cur.executemany("insert into oltp.warehouses (name, change_id) values (%s, %s)",
                        [(f"Склад {i}", change_id) for i in range(1, 6)])
        cur.executemany("insert into oltp.suppliers (name, change_id) values (%s, %s)",
                        [(f"Поставщик {i}", change_id) for i in range(1, 21)])
        models = range(1, 21)
    else:
        cur.execute("""
            update oltp.products set name = %s, modified_at = %s, change_id = %s
            where product_id = (select min(product_id) from oltp.products)
        """, (f"Ноутбук Pro {batch}", start, change_id))
        models = [f"X{batch}"]

    categories = cur.execute("select category_id, name from oltp.categories order by category_id").fetchall()
    cur.executemany("""
        insert into oltp.products (category_id, name, created_at, modified_at, change_id)
        values (%s, %s, %s, %s, %s)
    """, [(cid, f"{name} / модель {model}", start, start, change_id)
          for cid, name in categories for model in models])


# Распределяет движения по дням с учётом выходных и сезонности.
def daily_counts(start, days, movements):
    dates = [start + timedelta(days=i) for i in range(days)]
    weights = [(2 if d.weekday() < 5 else 1) * (2 if d.month >= 11 else 1) for d in dates]
    total = sum(weights)
    for day, weight in zip(dates, weights):
        count = round(movements * weight / total)
        if count:
            yield day, count
        movements -= count
        total -= weight


# Записывает документы за день и связывает их с товарными позициями.
def save_day(cur, documents, items):
    with cur.copy("""
        copy oltp.stock_documents (document_number, kind, operation_at, supplier_id,
            source_warehouse_id, destination_warehouse_id, change_id) from stdin
    """) as copy:
        for document in documents:
            copy.write_row(document)

    numbers = [doc[0] for doc in documents]
    ids = dict(cur.execute("""
        select document_number, document_id from oltp.stock_documents
        where document_number = any(%s)
    """, (numbers,)))
    with cur.copy("""
        copy oltp.stock_document_items (document_id, product_id, quantity, unit_price, change_id)
        from stdin
    """) as copy:
        for number, product, quantity, price, change_id in items:
            copy.write_row((ids[number], product, quantity, price, change_id))


# Формирует партию складских операций и обновляет остатки.
def generate(cur, batch, movements, days, seed, with_errors=False):
    cur.execute("select change_id from etl.state for update")
    cur.execute("select 1 from oltp.stock_documents where document_number = %s", (f"{batch}-1",))
    if cur.fetchone():
        print(f"Партия {batch} уже загружена.")
        return

    last = cur.execute("select max(operation_at) from oltp.stock_documents").fetchone()[0]
    if batch and not last:
        raise SystemExit("Сначала выполни первичную генерацию.")
    if not batch and last:
        raise SystemExit("В базе уже есть документы. Для продолжения укажи номер партии.")

    change_id = next_change(cur)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    if last:
        start = last.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    fill_catalog(cur, batch, start, change_id)

    cur.execute("""
        select p.product_id, c.name from oltp.products p
        join oltp.categories c using (category_id) order by p.product_id
    """)
    prices = {product: BASE_PRICES[category] for product, category in cur}
    products = list(prices)
    warehouses = [r[0] for r in cur.execute("select warehouse_id from oltp.warehouses order by warehouse_id")]
    suppliers = [r[0] for r in cur.execute("select supplier_id from oltp.suppliers order by supplier_id")]
    cur.execute("select warehouse_id, product_id, quantity from oltp.stock_balances")
    stock = {(w, p): q for w, p, q in cur}

    rng = Random(seed + batch)
    popular = rng.sample(products, 40)
    doc_no = 0
    for day, count in daily_counts(start, days, movements):
        documents, items = [], []
        while len(items) < count:
            doc_no += 1
            number = f"{batch}-{doc_no}"
            time = day + timedelta(hours=8 + 10 * len(items) / count)
            pool = popular if rng.random() < 0.4 else products
            chosen = rng.sample(pool, min(rng.randint(1, 4), count - len(items)))
            if batch and doc_no == 1:
                chosen = [products[-1], products[0]][:count]

            source, destination = rng.sample(warehouses, 2)
            supplier = None
            if rng.random() < 0.2 or any(stock.get((source, p), 0) == 0 for p in chosen):
                kind = "RECEIPT"
                source, destination = None, source
                supplier = rng.choice(suppliers)
            elif rng.random() < 0.75:
                kind = "SHIPMENT"
                destination = None
            else:
                kind = "TRANSFER"

            documents.append((number, kind, time, supplier, source, destination, change_id))
            for product in chosen:
                if source is None:
                    quantity = rng.randint(5, 15)
                else:
                    quantity = rng.randint(1, min(6, stock[source, product]))
                    stock[source, product] -= quantity
                if destination is not None:
                    key = (destination, product)
                    stock[key] = stock.get(key, 0) + quantity

                price = None
                if kind != "TRANSFER":
                    price = prices[product] * rng.randint(90, 110) // 100
                    if kind == "SHIPMENT":
                        price += price // 5
                items.append((number, product, quantity, price, change_id))
        save_day(cur, documents, items)

    if with_errors:
        number = f"{batch}-error"
        warehouse = warehouses[0]
        save_day(cur, [(number, "TRANSFER", start, None, warehouse, warehouse, change_id)],
                 [(number, products[0], 1, None, change_id)])
        doc_no += 1
        movements += 1
        print(f"Добавлено ошибочное перемещение {number} для проверки карантина.")

    cur.executemany("""
        insert into oltp.stock_balances (warehouse_id, product_id, quantity, change_id)
        values (%s, %s, %s, %s)
        on conflict (warehouse_id, product_id) do update
        set quantity = excluded.quantity, modified_at = now(), change_id = excluded.change_id
        where stock_balances.quantity <> excluded.quantity
    """, [(w, p, q, change_id) for (w, p), q in stock.items()])
    print(f"Партия {batch} с {start:%d.%m.%Y}, ревизия {change_id} — {doc_no} документов, {movements} движений.")


# Увеличивает первое поступление и соответствующий остаток на единицу.
def correct_receipt(cur):
    change_id = next_change(cur)
    row = cur.execute("""
        select movement_id, destination_warehouse_id, product_id, quantity
        from oltp.v_stock_movements where kind = 'RECEIPT' order by movement_id limit 1
    """).fetchone()
    if not row:
        raise SystemExit("Нет поступлений для исправления.")
    movement, warehouse, product, quantity = row
    cur.execute("""
        update oltp.stock_document_items set quantity = quantity + 1, modified_at = now(), change_id = %s
        where item_id = %s
    """, (change_id, movement))
    cur.execute("""
        update oltp.stock_balances set quantity = quantity + 1, modified_at = now(), change_id = %s
        where warehouse_id = %s and product_id = %s
    """, (change_id, warehouse, product))
    if cur.rowcount != 1:
        raise ValueError("Нет остатка для исправляемого поступления")
    print(f"Ревизия {change_id}, движение {movement} — количество {quantity} → {quantity + 1}.")


def main():
    parser = argparse.ArgumentParser(description="Генератор складских операций")
    parser.add_argument("--batch", type=int, default=0, help="0 — первичная загрузка, 1 и далее — инкременты")
    parser.add_argument("--movements", type=int)
    parser.add_argument("--days", type=int)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--with-errors", action="store_true", help="Добавить одно ошибочное перемещение в инкремент")
    parser.add_argument("--correct", action="store_true", help="Увеличить первое поступление на одну единицу")
    parser.add_argument("--preview", action="store_true", help="Показать результат и откатить транзакцию")
    args = parser.parse_args()
    movements = args.movements if args.movements is not None else (1000 if args.batch else 5000)
    days = args.days if args.days is not None else (1 if args.batch else 30)
    if args.batch < 0 or movements < 1 or days < 1:
        parser.error("Номер партии должен быть неотрицательным, а число движений и дней — положительным.")

    if args.with_errors and args.batch == 0:
        parser.error("--with-errors доступен только для инкремента с --batch больше нуля.")
    if args.correct and args.batch:
        parser.error("Исправление и генерацию инкремента запускай отдельно.")

    with psycopg.connect(DATABASE) as conn, conn.cursor() as cur:
        if args.correct:
            correct_receipt(cur)
        else:
            generate(cur, args.batch, movements, days, args.seed, args.with_errors)
        counts = cur.execute("""
            select kind, count(*) from oltp.v_stock_movements group by kind order by kind
        """).fetchall()
        negative = cur.execute("select count(*) from oltp.stock_balances where quantity < 0").fetchone()[0]
        if args.preview:
            conn.rollback()
            print("Пробный запуск. Транзакция отменена.")

    for kind, count in counts:
        print(f"{kind:<12} {count:>8}")
    print("Всего движений", sum(n for _, n in counts))
    print("Отрицательных остатков", negative)


if __name__ == "__main__":
    main()
