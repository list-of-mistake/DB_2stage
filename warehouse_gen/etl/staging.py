"""Staging-слой, журнал загрузок и карантин (этап 4)."""
from __future__ import annotations

import json
import uuid
from datetime import datetime
from typing import Any, Optional

from ..db import Database
from .contract import (
    CONTRACTS_BY_LOAD_ORDER,
    TableContract,
    get_contract,
)
from .watermark import (
    advance_watermark,
    ensure_watermarks_table,
    get_watermark,
)

# ---------------------------------------------------------------------------
# DDL: служебные таблицы ETL (идемпотентно, на случай чистой БД)
# ---------------------------------------------------------------------------
DDL_ETL_LOAD_LOG = """
CREATE TABLE IF NOT EXISTS etl.load_log (
    batch_id       UUID         PRIMARY KEY,
    started_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ,
    status         VARCHAR(20)  NOT NULL DEFAULT 'running',
    mode           VARCHAR(20)  NOT NULL,
    rows_read      BIGINT       NOT NULL DEFAULT 0,
    rows_loaded    BIGINT       NOT NULL DEFAULT 0,
    rows_rejected  BIGINT       NOT NULL DEFAULT 0,
    error_message  TEXT,
    CONSTRAINT chk_load_log_status CHECK (status IN ('running','success','failed','partial')),
    CONSTRAINT chk_load_log_mode   CHECK (mode   IN ('initial','incremental'))
);
CREATE INDEX IF NOT EXISTS ix_load_log_started_at ON etl.load_log(started_at);
"""

DDL_ETL_QUARANTINE = """
CREATE TABLE IF NOT EXISTS etl.quarantine (
    id             BIGSERIAL    PRIMARY KEY,
    batch_id       UUID         NOT NULL REFERENCES etl.load_log(batch_id) ON DELETE CASCADE,
    source_table   VARCHAR(100) NOT NULL,
    source_id      TEXT,
    raw_data       JSONB        NOT NULL,
    reject_reason  TEXT         NOT NULL,
    rejected_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_quarantine_batch_id     ON etl.quarantine(batch_id);
CREATE INDEX IF NOT EXISTS ix_quarantine_source_table ON etl.quarantine(source_table);
CREATE INDEX IF NOT EXISTS ix_quarantine_rejected_at  ON etl.quarantine(rejected_at);
"""

DDL_STAGING_SCHEMA = "CREATE SCHEMA IF NOT EXISTS staging;"

# ---------------------------------------------------------------------------
# Staging-таблицы: структура повторяет OLTP + _batch_id, _loaded_at
# ---------------------------------------------------------------------------
STAGING_DDL: dict[str, str] = {
    "categories": """
        CREATE TABLE IF NOT EXISTS staging.stg_categories (
            id           BIGINT,
            name         VARCHAR(200),
            parent_id    BIGINT,
            description  TEXT,
            created_at   TIMESTAMPTZ,
            modified_at  TIMESTAMPTZ,
            _batch_id    UUID        NOT NULL,
            _loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_stg_categories_batch ON staging.stg_categories(_batch_id);
        CREATE INDEX IF NOT EXISTS ix_stg_categories_id    ON staging.stg_categories(id);
    """,
    "products": """
        CREATE TABLE IF NOT EXISTS staging.stg_products (
            id              BIGINT,
            sku             VARCHAR(64),
            name            VARCHAR(500),
            category_id     BIGINT,
            unit            VARCHAR(16),
            purchase_price  NUMERIC(14,2),
            min_stock       NUMERIC(14,3),
            is_active       BOOLEAN,
            created_at      TIMESTAMPTZ,
            modified_at     TIMESTAMPTZ,
            _batch_id       UUID        NOT NULL,
            _loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_stg_products_batch ON staging.stg_products(_batch_id);
        CREATE INDEX IF NOT EXISTS ix_stg_products_id    ON staging.stg_products(id);
    """,
    "suppliers": """
        CREATE TABLE IF NOT EXISTS staging.stg_suppliers (
            id             BIGINT,
            name           VARCHAR(300),
            inn            VARCHAR(12),
            contact_email  VARCHAR(200),
            contact_phone  VARCHAR(50),
            address        TEXT,
            is_active      BOOLEAN,
            created_at     TIMESTAMPTZ,
            modified_at    TIMESTAMPTZ,
            _batch_id      UUID        NOT NULL,
            _loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_stg_suppliers_batch ON staging.stg_suppliers(_batch_id);
        CREATE INDEX IF NOT EXISTS ix_stg_suppliers_id    ON staging.stg_suppliers(id);
    """,
    "warehouses": """
        CREATE TABLE IF NOT EXISTS staging.stg_warehouses (
            id           BIGINT,
            code         VARCHAR(32),
            name         VARCHAR(200),
            address      TEXT,
            is_active    BOOLEAN,
            created_at   TIMESTAMPTZ,
            modified_at  TIMESTAMPTZ,
            _batch_id    UUID        NOT NULL,
            _loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_stg_warehouses_batch ON staging.stg_warehouses(_batch_id);
        CREATE INDEX IF NOT EXISTS ix_stg_warehouses_id    ON staging.stg_warehouses(id);
    """,
    "receipts": """
        CREATE TABLE IF NOT EXISTS staging.stg_receipts (
            id               BIGINT,
            document_number  VARCHAR(64),
            supplier_id      BIGINT,
            warehouse_id     BIGINT,
            receipt_date     DATE,
            status           VARCHAR(16),
            comment          TEXT,
            created_at       TIMESTAMPTZ,
            modified_at      TIMESTAMPTZ,
            _batch_id        UUID        NOT NULL,
            _loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_stg_receipts_batch ON staging.stg_receipts(_batch_id);
        CREATE INDEX IF NOT EXISTS ix_stg_receipts_id    ON staging.stg_receipts(id);
    """,
    "receipt_items": """
        CREATE TABLE IF NOT EXISTS staging.stg_receipt_items (
            id           BIGINT,
            receipt_id   BIGINT,
            product_id   BIGINT,
            quantity     NUMERIC(14,3),
            price        NUMERIC(14,2),
            line_total   NUMERIC(16,2),
            created_at   TIMESTAMPTZ,
            modified_at  TIMESTAMPTZ,
            _batch_id    UUID        NOT NULL,
            _loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_stg_receipt_items_batch ON staging.stg_receipt_items(_batch_id);
        CREATE INDEX IF NOT EXISTS ix_stg_receipt_items_id    ON staging.stg_receipt_items(id);
    """,
    "shipments": """
        CREATE TABLE IF NOT EXISTS staging.stg_shipments (
            id               BIGINT,
            document_number  VARCHAR(64),
            warehouse_id     BIGINT,
            customer_name    VARCHAR(300),
            shipment_date    DATE,
            status           VARCHAR(16),
            comment          TEXT,
            created_at       TIMESTAMPTZ,
            modified_at      TIMESTAMPTZ,
            _batch_id        UUID        NOT NULL,
            _loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_stg_shipments_batch ON staging.stg_shipments(_batch_id);
        CREATE INDEX IF NOT EXISTS ix_stg_shipments_id    ON staging.stg_shipments(id);
    """,
    "shipment_items": """
        CREATE TABLE IF NOT EXISTS staging.stg_shipment_items (
            id           BIGINT,
            shipment_id  BIGINT,
            product_id   BIGINT,
            quantity     NUMERIC(14,3),
            price        NUMERIC(14,2),
            line_total   NUMERIC(16,2),
            created_at   TIMESTAMPTZ,
            modified_at  TIMESTAMPTZ,
            _batch_id    UUID        NOT NULL,
            _loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_stg_shipment_items_batch ON staging.stg_shipment_items(_batch_id);
        CREATE INDEX IF NOT EXISTS ix_stg_shipment_items_id    ON staging.stg_shipment_items(id);
    """,
    "stock_movements": """
        CREATE TABLE IF NOT EXISTS staging.stg_stock_movements (
            id                    BIGINT,
            movement_type         VARCHAR(20),
            product_id            BIGINT,
            warehouse_id          BIGINT,
            quantity              NUMERIC(14,3),
            movement_date         TIMESTAMPTZ,
            source_document_type  VARCHAR(20),
            source_document_id    BIGINT,
            transfer_pair_id      BIGINT,
            comment               TEXT,
            created_at            TIMESTAMPTZ,
            modified_at           TIMESTAMPTZ,
            _batch_id             UUID        NOT NULL,
            _loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_stg_stock_movements_batch ON staging.stg_stock_movements(_batch_id);
        CREATE INDEX IF NOT EXISTS ix_stg_stock_movements_id    ON staging.stg_stock_movements(id);
    """,
}

# Список колонок источника (без _batch_id/_loaded_at) для INSERT ... SELECT
SOURCE_COLUMNS: dict[str, list[str]] = {
    "categories": ["id", "name", "parent_id", "description", "created_at", "modified_at"],
    "products": ["id", "sku", "name", "category_id", "unit", "purchase_price",
                 "min_stock", "is_active", "created_at", "modified_at"],
    "suppliers": ["id", "name", "inn", "contact_email", "contact_phone",
                  "address", "is_active", "created_at", "modified_at"],
    "warehouses": ["id", "code", "name", "address", "is_active", "created_at", "modified_at"],
    "receipts": ["id", "document_number", "supplier_id", "warehouse_id",
                 "receipt_date", "status", "comment", "created_at", "modified_at"],
    "receipt_items": ["id", "receipt_id", "product_id", "quantity", "price",
                      "line_total", "created_at", "modified_at"],
    "shipments": ["id", "document_number", "warehouse_id", "customer_name",
                  "shipment_date", "status", "comment", "created_at", "modified_at"],
    "shipment_items": ["id", "shipment_id", "product_id", "quantity", "price",
                       "line_total", "created_at", "modified_at"],
    "stock_movements": ["id", "movement_type", "product_id", "warehouse_id",
                        "quantity", "movement_date", "source_document_type",
                        "source_document_id", "transfer_pair_id", "comment",
                        "created_at", "modified_at"],
}


# ---------------------------------------------------------------------------
# Bootstrap
# ---------------------------------------------------------------------------
def ensure_etl_tables(db: Database) -> None:
    db.execute("CREATE SCHEMA IF NOT EXISTS etl")
    db.execute(DDL_ETL_LOAD_LOG)
    db.execute(DDL_ETL_QUARANTINE)


def bootstrap_staging(db: Database) -> None:
    """Создаёт схему staging и все 9 таблиц stg_* (идемпотентно)."""
    ensure_etl_tables(db)
    ensure_watermarks_table(db)
    db.execute(DDL_STAGING_SCHEMA)
    for ddl in STAGING_DDL.values():
        db.execute(ddl)


# ---------------------------------------------------------------------------
# Журнал загрузок (etl.load_log)
# ---------------------------------------------------------------------------
def start_batch(db: Database, mode: str) -> str:
    """Регистрирует запуск ETL со статусом 'running'. Не коммитит."""
    batch_id = str(uuid.uuid4())
    with db.conn.cursor() as cur:
        cur.execute(
            "INSERT INTO etl.load_log (batch_id, mode, status) "
            "VALUES (%s, %s, 'running')",
            (batch_id, mode),
        )
    return batch_id


def finish_batch(
    db: Database,
    batch_id: str,
    status: str,
    *,
    rows_read: int = 0,
    rows_loaded: int = 0,
    rows_rejected: int = 0,
    error_message: Optional[str] = None,
) -> None:
    """Завершает батч: статус, счётчики, finished_at. Не коммитит."""
    with db.conn.cursor() as cur:
        cur.execute(
            """
            UPDATE etl.load_log
               SET finished_at = now(),
                   status = %s,
                   rows_read = %s,
                   rows_loaded = %s,
                   rows_rejected = %s,
                   error_message = %s
             WHERE batch_id = %s
            """,
            (status, rows_read, rows_loaded, rows_rejected, error_message, batch_id),
        )


# ---------------------------------------------------------------------------
# Карантин
# ---------------------------------------------------------------------------
def add_to_quarantine(
    db: Database,
    batch_id: str,
    source_table: str,
    source_id: Any,
    raw_data: dict[str, Any],
    reject_reason: str,
) -> None:
    """Добавляет отвергнутую запись в etl.quarantine. Не коммитит."""
    payload = json.dumps(raw_data, ensure_ascii=False, default=str)
    with db.conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl.quarantine
                (batch_id, source_table, source_id, raw_data, reject_reason)
            VALUES (%s, %s, %s, %s::jsonb, %s)
            """,
            (
                batch_id,
                source_table,
                None if source_id is None else str(source_id),
                payload,
                reject_reason,
            ),
        )


# ---------------------------------------------------------------------------
# Извлечение OLTP -> Staging
# ---------------------------------------------------------------------------
def _build_extract_sql(contract: TableContract, initial: bool) -> tuple[str, list[Any]]:
    """Строит SQL для извлечения из public.<table> с учётом watermark."""
    cols = ", ".join(SOURCE_COLUMNS[contract.table])
    table = contract.table

    if initial:
        return (
            f"SELECT {cols} FROM public.{table} "
            f"ORDER BY {contract.wm_column}, id",
            [],
        )

    if contract.wm_type == "timestamp":
        # watermark по modified_at + tie-breaker по id
        return (
            f"SELECT {cols} FROM public.{table} "
            f"WHERE (modified_at > %s) OR (modified_at = %s AND id > %s) "
            f"ORDER BY modified_at, id",
            [None, None, None],  # подставляются в extract_table_to_staging
        )
    else:
        return (
            f"SELECT {cols} FROM public.{table} "
            f"WHERE {contract.wm_column} > %s "
            f"ORDER BY {contract.wm_column}",
            [None],
        )


def extract_table_to_staging(
    db: Database,
    table_name: str,
    batch_id: str,
    *,
    limit: Optional[int] = None,
) -> dict[str, Any]:
    """Извлекает изменения из public.<table> в staging.stg_<table>.

    Возвращает dict с rows_read, max_modified_at, max_id.
    Не обновляет watermark и не коммитит — это делает вызывающий код.
    """
    contract = get_contract(table_name)
    wm = get_watermark(db, table_name)
    initial = wm["is_initial"]

    cols = SOURCE_COLUMNS[table_name]
    cols_sql = ", ".join(cols)

    params: list[Any] = []
    if initial:
        where_sql = ""
        order_sql = f"ORDER BY {contract.wm_column}, id"
    elif contract.wm_type == "timestamp":
        last_mod: datetime = wm["last_modified_at"]
        last_id: int = wm["last_source_id"] if wm["last_source_id"] is not None else 0
        where_sql = "WHERE (modified_at > %s) OR (modified_at = %s AND id > %s)"
        params.extend([last_mod, last_mod, last_id])
        order_sql = "ORDER BY modified_at, id"
    else:
        last_id = wm["last_source_id"] if wm["last_source_id"] is not None else 0
        where_sql = f"WHERE {contract.wm_column} > %s"
        params.append(last_id)
        order_sql = f"ORDER BY {contract.wm_column}"

    limit_sql = ""
    if limit is not None:
        limit_sql = f" LIMIT {int(limit)}"

    # Вставляем в staging через CTE, чтобы сразу получить count и max
    sql = f"""
        WITH src AS (
            SELECT {cols_sql}
              FROM public.{table_name}
              {where_sql}
              {order_sql}
              {limit_sql}
        ),
        ins AS (
            INSERT INTO staging.stg_{table_name} ({cols_sql}, _batch_id)
            SELECT {cols_sql}, %s FROM src
            RETURNING modified_at, id
        )
        SELECT count(*) AS rows_read, max(modified_at) AS max_mod, max(id) AS max_id
          FROM ins
    """
    # Параметр _batch_id идёт после параметров WHERE
    params.append(batch_id)

    with db.conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        rows_read, max_mod, max_id = cur.fetchone()

    return {
        "table": table_name,
        "initial": initial,
        "rows_read": int(rows_read or 0),
        "max_modified_at": max_mod,
        "max_id": max_id,
    }


def run_staging_load(
    db: Database,
    mode: str,
    *,
    advance_wm: bool = True,
    limit_per_table: Optional[int] = None,
) -> str:
    """Оркестратор загрузки OLTP -> Staging для всех таблиц контракта.

    Создаёт батч в etl.load_log, извлекает таблицы в порядке load_order,
    при необходимости двигает watermark и закрывает батч.

    Возвращает batch_id.
    """
    if mode not in ("initial", "incremental"):
        raise ValueError("mode должен быть 'initial' или 'incremental'")

    bootstrap_staging(db)

    batch_id = start_batch(db, mode)
    total_read = 0

    try:
        for contract in CONTRACTS_BY_LOAD_ORDER:
            res = extract_table_to_staging(
                db,
                contract.table,
                batch_id,
                limit=limit_per_table,
            )
            total_read += res["rows_read"]

            if advance_wm and res["rows_read"] > 0:
                if contract.wm_type == "timestamp":
                    advance_watermark(
                        db,
                        contract.table,
                        last_modified_at=res["max_modified_at"],
                        last_source_id=res["max_id"],
                    )
                else:
                    advance_watermark(
                        db,
                        contract.table,
                        last_source_id=res["max_id"],
                    )

        finish_batch(
            db,
            batch_id,
            "success",
            rows_read=total_read,
            rows_loaded=total_read,
            rows_rejected=0,
        )
        db.commit()
        return batch_id

    except Exception as exc:
        db.rollback()
        # Фиксируем факт сбоя отдельной транзакцией
        try:
            fail_batch = start_batch(db, mode)
            finish_batch(
                db,
                fail_batch,
                "failed",
                rows_read=total_read,
                rows_loaded=0,
                rows_rejected=0,
                error_message=str(exc)[:2000],
            )
            db.commit()
        except Exception:
            db.rollback()
        raise