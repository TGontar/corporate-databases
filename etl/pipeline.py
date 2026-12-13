import argparse
import os
from datetime import datetime
from pathlib import Path

import psycopg
from psycopg.rows import namedtuple_row

from staging import cleanup, stage

from load import load

from marts import build_marts


DATABASE = f"postgresql://warehouse:warehouse@localhost:{os.getenv('WAREHOUSE_PG_PORT', '5432')}/warehouse"


# Записывает журнал запуска в отдельный каталог.
def save_result(step, batch_id, result):
    run_id = f"{datetime.now():%Y%m%d-%H%M%S-%f}-{batch_id}"
    root = Path(__file__).resolve().parents[1] / "results" / step
    run = Path(os.getenv("ETL_RESULTS_DIR", root)) / run_id
    run.mkdir(parents=True, exist_ok=True)
    filename = "staging.log" if step == "05" else "etl.log"
    (run / filename).write_text(result, encoding="utf-8")


# Определяет границы новой партии или восстанавливает её из staging после сбоя.
def prepare_batch(cur, batch_id, step):
    with cur.connection.transaction():
        cur.execute("set transaction isolation level repeatable read")
        watermark, high = cur.execute("select watermark, change_id from etl.state").fetchone()
        if step == "05":
            watermark = 0

        previous = cur.execute("""
            select * from etl.batches
            where staging_batch_id is not null and status in ('running', 'failed')
              and min_change_id = %s
            order by batch_id desc limit 1
        """, (watermark + 1,)).fetchone()
        attempt = 1
        source = None
        stats = (0, 0, 0, 0)
        if previous and step in ("07", "08"):
            if previous.status == "running":
                cur.execute("""
                    update etl.batches set status = 'failed', finished_at = clock_timestamp(),
                        error_message = 'Запуск прерван' where batch_id = %s
                """, (previous.batch_id,))
            source = previous.staging_batch_id
            high = previous.max_change_id
            attempt = previous.attempt + 1
            stats = (previous.rows_read, previous.rows_rejected, previous.catalog_read, previous.catalog_rejected)
        elif high > watermark:
            stats = stage(cur, batch_id, watermark, high)
            if step in ("07", "08"):
                source = batch_id

        cleanup(cur)
        first = watermark + 1 if high > watermark else None
        return cur.execute("""
            update etl.batches set rows_read = %s, rows_rejected = %s, catalog_read = %s,
                catalog_rejected = %s, min_change_id = %s, max_change_id = %s,
                staging_batch_id = %s, attempt = %s
            where batch_id = %s returning *
        """, (*stats, first, high, source, attempt, batch_id)).fetchone()


# Запускает этапы ETL, фиксирует результат и обновляет контрольную точку.
def run(step="08"):
    with psycopg.connect(DATABASE, autocommit=True, row_factory=namedtuple_row) as conn, conn.cursor() as cur:
        cur.execute("select pg_advisory_lock(hashtext('warehouse-etl'))")
        batch_id = cur.execute("insert into etl.batches default values returning batch_id").fetchone()[0]
        phase = "staging"
        loaded = dimensions = 0
        try:
            batch = prepare_batch(cur, batch_id, step)
            status = "staged" if step == "05" else "success"
            details = ""
            if batch.min_change_id is None:
                details = "Новых изменений нет. ClickHouse не обновлялся.\n"
            elif step != "05":
                phase = "load"

                loaded, dimensions, details = load(cur, batch)
                if step in ("07", "08"):
                    phase = "marts"

                    details += build_marts(cur, batch)

            phase = "journal"
            with conn.transaction():
                if batch.staging_batch_id:
                    cur.execute("update etl.state set watermark = %s", (batch.max_change_id,))
                cur.execute("""
                    update etl.batches set status = %s, finished_at = clock_timestamp(),
                        rows_loaded = %s, dimension_rows = %s where batch_id = %s
                """, (status, loaded, dimensions, batch_id))
        except Exception as error:
            cur.execute("""
                update etl.batches set status = 'failed', finished_at = clock_timestamp(),
                    failed_step = %s, error_message = %s, rows_loaded = %s, dimension_rows = %s
                where batch_id = %s
            """, (phase, str(error), loaded, dimensions, batch_id))
            save_result(step, batch_id, f"Партия {batch_id} — ошибка на этапе {phase}\n{error}\n")
            raise

    result = (
        f"Партия {batch_id} — {status}, попытка {batch.attempt}, ревизия {batch.max_change_id}\n"
        f"Справочники    получено {batch.catalog_read}, принято {batch.catalog_read - batch.catalog_rejected}, "
        f"отклонено {batch.catalog_rejected}\n"
        f"Движения       получено {batch.rows_read}, принято {batch.rows_read - batch.rows_rejected}, "
        f"отклонено {batch.rows_rejected}\n"
        f"{details}"
    )
    print(result, end="")
    save_result(step, batch_id, result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Загрузка данных склада")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--staging-only", dest="step", action="store_const", const="05", help="Только staging")
    mode.add_argument("--dwh-only", dest="step", action="store_const", const="06", help="Загрузить DWH без витрин")
    mode.add_argument("--step", choices=("07", "08"), help="Номер этапа для сохранения результатов")
    parser.set_defaults(step="08")
    run(parser.parse_args().step)
