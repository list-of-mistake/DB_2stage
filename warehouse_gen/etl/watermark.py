
from datetime import datetime
from typing import Optional

from ..db import Database


# DDL-заготовка. Создаётся один раз (bootstrap_watermarks) и дальше
# не трогается. Храним здесь, чтобы модуль был самодостаточным.
DDL_WATERMARKS = """
CREATE TABLE IF NOT EXISTS etl.watermarks (
    table_name        text PRIMARY KEY,
    last_modified_at  timestamptz,
    last_source_id    bigint,
    updated_at        timestamptz NOT NULL DEFAULT now()
);
"""


# ---------------------------------------------------------------------------
# Инициализация
# ---------------------------------------------------------------------------
def ensure_watermarks_table(db: Database) -> None:
    """Создаёт etl.watermarks, если её ещё нет. Идемпотентно."""
    db.execute(DDL_WATERMARKS)


def init_watermarks(db: Database, table_names: list[str]) -> None:
    """Создаёт строки для заданных таблиц со значениями NULL.

    Идемпотентно: ON CONFLICT DO NOTHING — если строка уже есть,
    она не перезаписывается.
    """
    if not table_names:
        return
    with db.conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO etl.watermarks (table_name) VALUES (%s) "
            "ON CONFLICT (table_name) DO NOTHING",
            [(t,) for t in table_names],
        )


def bootstrap_watermarks(db: Database) -> None:
    """Создаёт таблицу и заполняет её строками для всех таблиц контракта.

    Удобно вызывать один раз при первом деплое ETL.
    Не коммитит — коммит на вызывающем коде.
    """
    # локальный импорт, чтобы избежать циклической зависимости
    # (contract ни от чего не зависит, но импорт внутри функции нагляднее)
    from .contract import all_table_names

    ensure_watermarks_table(db)
    init_watermarks(db, all_table_names())


# ---------------------------------------------------------------------------
# Чтение
# ---------------------------------------------------------------------------
def get_watermark(db: Database, table_name: str) -> dict:
    """Читает строку watermark'а для таблицы.

    Возвращает dict:
        {
            'table_name':       str,
            'last_modified_at': datetime | None,
            'last_source_id':   int | None,
            'updated_at':       datetime | None,
            'is_initial':       bool,   # True, если оба поля None
        }

    Исключения:
        ValueError — если записи для table_name нет в etl.watermarks.
        Это сигнал, что ETL запущен до bootstrap_watermarks().
    """
    rows = db.fetch(
        "SELECT table_name, last_modified_at, last_source_id, updated_at "
        "FROM etl.watermarks WHERE table_name = %s",
        (table_name,),
    )
    if not rows:
        raise ValueError(
            f"watermark для {table_name!r} не найден. "
            f"Вызовите bootstrap_watermarks() перед первым запуском ETL."
        )
    name, last_mod, last_id, updated_at = rows[0]
    return {
        "table_name": name,
        "last_modified_at": last_mod,
        "last_source_id": last_id,
        "updated_at": updated_at,
        "is_initial": last_mod is None and last_id is None,
    }


def get_all_watermarks(db: Database) -> dict[str, dict]:
    """Читает все watermark'и одним запросом (для мониторинга/отчёта)."""
    rows = db.fetch(
        "SELECT table_name, last_modified_at, last_source_id, updated_at "
        "FROM etl.watermarks"
    )
    return {
        name: {
            "table_name": name,
            "last_modified_at": lm,
            "last_source_id": li,
            "updated_at": ua,
            "is_initial": lm is None and li is None,
        }
        for name, lm, li, ua in rows
    }


# ---------------------------------------------------------------------------
# Обновление
# ---------------------------------------------------------------------------
def advance_watermark(
    db: Database,
    table_name: str,
    last_modified_at: Optional[datetime] = None,
    last_source_id: Optional[int] = None,
) -> None:
    """Обновляет watermark в ТЕКУЩЕЙ транзакции.

    Аргументы:
        last_modified_at — новое значение для колонки modified_at
                           (используется для справочников и документов).
        last_source_id   — новое значение для колонки id
                           (используется для append-only фактов).

    Поведение:
        * Если оба аргумента None — no-op (ничего не делает).
        * Если хотя бы один передан — обновляет соответствующую колонку
          и всегда ставит updated_at = now().
        * Не коммитит. Коммит — на вызывающем коде, в одной транзакции
          с загрузкой батча.

    Исключения:
        ValueError — если строка для table_name отсутствует.
    """
    if last_modified_at is None and last_source_id is None:
        return

    set_parts: list[str] = []
    params: list = []

    if last_modified_at is not None:
        set_parts.append("last_modified_at = %s")
        params.append(last_modified_at)
    if last_source_id is not None:
        set_parts.append("last_source_id = %s")
        params.append(last_source_id)

    set_parts.append("updated_at = now()")
    params.append(table_name)

    sql = f"UPDATE etl.watermarks SET {', '.join(set_parts)} WHERE table_name = %s"

    with db.conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        if cur.rowcount == 0:
            raise ValueError(
                f"watermark для {table_name!r} не найден. "
                f"Вызовите bootstrap_watermarks() перед первым запуском ETL."
            )


def reset_watermark(db: Database, table_name: str) -> None:
    """Сбрасывает watermark в NULL (для переигровки initial load / тестов).

    Не коммитит.
    """
    with db.conn.cursor() as cur:
        cur.execute(
            "UPDATE etl.watermarks "
            "SET last_modified_at = NULL, last_source_id = NULL, updated_at = now() "
            "WHERE table_name = %s",
            (table_name,),
        )
        if cur.rowcount == 0:
            raise ValueError(f"watermark для {table_name!r} не найден.")