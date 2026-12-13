import argparse
import os
import subprocess
import sys
from contextlib import suppress
from pathlib import Path
from unittest.mock import patch

import psycopg
from psycopg.rows import namedtuple_row

from load import connect_clickhouse
from marts import check_marts
from pipeline import DATABASE, run


def generate(*args):
    script = Path(__file__).resolve().parents[1] / "generator" / "generate.py"
    subprocess.run([sys.executable, script, *args], check=True)


# Возвращает последний запуск ETL и текущую контрольную точку.
def latest(pg):
    return pg.execute("""
        select b.*, s.watermark from etl.batches b cross join etl.state s
        order by batch_id desc limit 1
    """).fetchone()


# Собирает контрольные показатели фактов, версий товаров и витрин.
def totals(ch):
    return ch.query("""
        select count() as facts, uniqExact(movement_id) as ids, sum(amount) as amount,
               argMinIf(quantity, movement_id, kind = 'RECEIPT') as first_qty,
               (select count() from dim_product) as versions,
               (select sum(receipt_amount + shipment_amount) from mart.daily_turnover) as turnover,
               (select sum(closing_qty) from mart.daily_stock where day = (select max(day) from mart.daily_stock)) as stock
        from fact_movements
    """).first_item


# Сверяет принятые движения и остатки в PostgreSQL, хранилище и витринах.
def audit(pg, ch):
    source = pg.execute("""
        select kind, count(*), sum(quantity), coalesce(sum(quantity * unit_price), 0)
        from oltp.v_stock_movements m
        where not exists (
            select 1 from quarantine.rejected_rows q where q.entity = 'movements'
            and q.source_id = m.movement_id and (q.raw_data->>'change_id')::bigint = m.change_id
        )
        group by kind order by kind
    """).fetchall()
    facts = ch.query("""
        select kind, count(), sum(quantity), sum(amount) from fact_movements group by kind order by kind
    """).result_rows
    if source != facts:
        raise ValueError(f"Движения расходятся. PostgreSQL {source}, ClickHouse {facts}")
    change_id, watermark = pg.execute("select change_id, watermark from etl.state").fetchone()
    if change_id != watermark:
        raise ValueError("В источнике есть незагруженные изменения")
    print(check_marts(pg, ch, "mart.daily_turnover", "mart.daily_stock", watermark), end="")
    print("Движения по типам совпали с PostgreSQL")


# Проверяет восемь сценариев ETL на отдельном стенде.
def verify(pg, ch):
    results = []

    def check(title, passed, details):
        if not passed:
            raise ValueError(f"{title} — проверка не пройдена. {details}")
        results.append(f"{len(results) + 1}  {title:<26} OK  {details}")

    if pg.execute("select change_id, watermark from etl.state").fetchone() != (0, 0) or totals(ch)["facts"]:
        raise ValueError("Для испытаний нужен пустой стенд")

    generate()
    run()
    initial = totals(ch)
    check("Первичная загрузка", latest(pg).rows_loaded == initial["facts"] == 5000, f"{initial['facts']} фактов")
    run()
    repeat = latest(pg)
    check("Повтор без изменений", repeat.rows_read == repeat.rows_loaded == 0 and totals(ch) == initial,
          f"прочитано {repeat.rows_read}, загружено {repeat.rows_loaded}")

    generate("--batch", "1", "--with-errors")
    run()
    delta, before = latest(pg), totals(ch)
    check("Инкремент", delta.rows_read == 1001 and delta.rows_loaded == 1000 and before["facts"] == 6000,
          f"загружено {delta.rows_loaded}, всего {before['facts']}")
    rejected = pg.execute("select source_id, error_code, reason from quarantine.rejected_rows").fetchall()

    generate("--correct")
    with patch("pipeline.build_marts", side_effect=InterruptedError("Сбой перед витринами")), suppress(InterruptedError):
        run()
    failed, partial = latest(pg), totals(ch)
    run()
    retry, after = latest(pg), totals(ch)
    history = pg.execute("select status from etl.batches where batch_id = %s", (failed.batch_id,)).fetchone()
    check("Исправление движения", retry.rows_loaded == 1 and after["first_qty"] == before["first_qty"] + 1
          and after["stock"] == before["stock"] + 1, f"количество {before['first_qty']} → {after['first_qty']}")
    check("Карантин", delta.rows_rejected == len(rejected) == 1 and rejected[0].error_code == "transfer"
          and ch.command(f"select count() from fact_movements where movement_id = {rejected[0].source_id}") == 0,
          f"отклонено {len(rejected)}")
    check("Восстановление", history == ("failed",) and failed.failed_step == "marts" and failed.attempt == 1
          and partial["first_qty"] == after["first_qty"] and partial["stock"] == before["stock"]
          and failed.watermark == delta.watermark == 2 and retry.watermark == failed.max_change_id == 3
          and retry.status == "success" and retry.attempt == 2 and retry.staging_batch_id == failed.batch_id,
          f"watermark {failed.watermark} → {retry.watermark}")
    check("Отсутствие дублей", after["facts"] == after["ids"] == 6000, f"{after['ids']} уникальных движений")
    audit(pg, ch)
    check("Сквозная сверка", after["amount"] == after["turnover"], f"оборот {after['amount']}, остаток {after['stock']}")

    print(f"\nКарантин — движение {rejected[0].source_id}, {rejected[0].error_code}, {rejected[0].reason}")
    print("Партия  Staging  Попытка  Статус   Шаг ошибки  Watermark")
    for b in (failed, retry):
        print(f"{b.batch_id:6}  {b.staging_batch_id:7}  {b.attempt:7}  {b.status:8} {b.failed_step or '-':11} {b.watermark}")
    print(f"\nРезультаты испытаний — {len(results)}/8")
    print(*results, sep="\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Испытания и сверка склада")
    parser.add_argument("--audit", action="store_true", help="Только сверка текущих данных")
    args = parser.parse_args()
    if not args.audit and (os.getenv("WAREHOUSE_PG_PORT"), os.getenv("WAREHOUSE_CH_PORT")) != ("15432", "18123"):
        parser.error("Для испытаний на отдельном стенде используй make verify")
    with psycopg.connect(DATABASE, autocommit=True, row_factory=namedtuple_row) as pg, connect_clickhouse() as ch:
        if args.audit:
            audit(pg, ch)
        else:
            verify(pg, ch)
