"""Этап 6: Data Quality + загрузка Staging (PostgreSQL) -> DWH (ClickHouse)."""
from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Optional

import clickhouse_connect

from ..db import Database
from .contract import dimension_tables
from .staging import add_to_quarantine, finish_batch, start_batch

# ---------------------------------------------------------------------------
# DDL учёта загруженных staging-батчей
# ---------------------------------------------------------------------------
DDL_DWH_TRACKING = """
CREATE TABLE IF NOT EXISTS etl.dwh_loaded_staging_batches (
    staging_batch_id UUID PRIMARY KEY,
    dwh_batch_id     UUID NOT NULL REFERENCES etl.load_log(batch_id) ON DELETE RESTRICT,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

ALLOWED_MOVEMENT_TYPES = {
    "RECEIPT", "SHIPMENT", "TRANSFER_IN", "TRANSFER_OUT",
    "ADJUSTMENT_PLUS", "ADJUSTMENT_MINUS",
}
POSITIVE_TYPES = {"RECEIPT", "TRANSFER_IN", "ADJUSTMENT_PLUS"}
NEGATIVE_TYPES = {"SHIPMENT", "TRANSFER_OUT", "ADJUSTMENT_MINUS"}
ALLOWED_SOURCE_DOC_TYPES = {"receipt", "shipment", "transfer", "adjustment"}
ALLOWED_UNITS = {"шт", "кг", "г", "л", "мл", "м", "м2", "м3", "упак"}

STAGING_TABLES = [
    "categories", "products", "suppliers", "warehouses",
    "receipts", "receipt_items", "shipments", "shipment_items",
    "stock_movements",
]

# ---------------------------------------------------------------------------
# Конфигурация измерений
# ---------------------------------------------------------------------------
DIM_CONFIG = {
    "categories": {
        "id_col": "category_id",
        "source_id": "id",
        "attrs": ["name", "parent_id", "description"],
        "ch_cols": [
            "category_id", "name", "parent_id", "description",
            "version", "valid_from", "_batch_id", "_loaded_at",
        ],
        "date_src": "modified_at",
    },
    "products": {
        "id_col": "product_id",
        "source_id": "id",
        "attrs": [
            "sku", "name", "category_id", "unit",
            "purchase_price", "min_stock", "is_active",
        ],
        "ch_cols": [
            "product_id", "sku", "name", "category_id", "unit",
            "purchase_price", "min_stock", "is_active",
            "version", "valid_from", "_batch_id", "_loaded_at",
        ],
        "date_src": "modified_at",
    },
    "suppliers": {
        "id_col": "supplier_id",
        "source_id": "id",
        "attrs": [
            "name", "inn", "contact_email", "contact_phone",
            "address", "is_active",
        ],
        "ch_cols": [
            "supplier_id", "name", "inn", "contact_email", "contact_phone",
            "address", "is_active", "version", "valid_from",
            "_batch_id", "_loaded_at",
        ],
        "date_src": "modified_at",
    },
    "warehouses": {
        "id_col": "warehouse_id",
        "source_id": "id",
        "attrs": ["code", "name", "address", "is_active"],
        "ch_cols": [
            "warehouse_id", "code", "name", "address", "is_active",
            "version", "valid_from", "_batch_id", "_loaded_at",
        ],
        "date_src": "modified_at",
    },
}

FACT_CH_COLS = [
    "movement_id", "movement_type", "product_id", "warehouse_id", "quantity",
    "movement_date", "source_document_type", "source_document_id",
    "transfer_pair_id", "comment", "created_at", "modified_at",
    "_batch_id", "_loaded_at",
]

# ---------------------------------------------------------------------------
# Утилиты
# ---------------------------------------------------------------------------
def get_ch_client(
    host: str = "localhost",
    port: int = 8123,
    username: str = "default",
    password: str = "",
    database: str = "dwh",
):
    return clickhouse_connect.get_client(
        host=host, port=port, username=username,
        password=password, database=database,
    )


def ensure_dwh_tracking(db: Database) -> None:
    db.execute(DDL_DWH_TRACKING)


def fetch_rows_dict(db: Database, sql: str, params: tuple = ()) -> list[dict]:
    with db.conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def _to_dt(val: Any) -> Optional[datetime]:
    if val is None:
        return None
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            return val.astimezone(timezone.utc).replace(tzinfo=None)
        return val
    return val


def _to_dec(val: Any, places: int) -> Optional[Decimal]:
    if val is None:
        return None
    d = Decimal(str(val))
    q = Decimal(1).scaleb(-places)
    return d.quantize(q)


def _norm_attr(attr: str, val: Any) -> Any:
    if attr == "is_active":
        return 1 if val else 0
    if attr == "purchase_price":
        return _to_dec(val, 2)
    if attr == "min_stock":
        return _to_dec(val, 3)
    if attr in ("parent_id", "category_id"):
        return None if val is None else int(val)
    if attr in (
        "name", "sku", "unit", "code", "inn",
        "contact_email", "contact_phone", "address", "description",
    ):
        return None if val is None else str(val)
    return val


def _dt_key(r: dict) -> datetime:
    return (
        r.get("modified_at")
        or r.get("created_at")
        or datetime.min.replace(tzinfo=timezone.utc)
    )


# ---------------------------------------------------------------------------
# Валидация измерений (DQ)
# ---------------------------------------------------------------------------
def validate_dim_row(
    table: str,
    r: dict,
    *,
    known_ids: Optional[set[int]] = None,
    known_category_ids: Optional[set[int]] = None,
) -> Optional[str]:
    if r.get("id") is None:
        return "id is NULL"

    if table == "categories":
        if not r.get("name"):
            return "name is empty"
        pid = r.get("parent_id")
        if pid is not None:
            pid_int = int(pid)
            if pid_int == int(r["id"]):
                return "parent_id = id (self-reference)"
            if known_ids is not None and pid_int not in known_ids:
                return f"unknown parent_id: {pid}"
        return None

    if table == "products":
        if not r.get("sku"):
            return "sku is empty"
        if not r.get("name"):
            return "name is empty"
        cid = r.get("category_id")
        if cid is None:
            return "category_id is NULL"
        if known_category_ids is not None and int(cid) not in known_category_ids:
            return f"unknown category_id: {cid}"
        if r.get("unit") not in ALLOWED_UNITS:
            return f"invalid unit: {r.get('unit')}"
        if r.get("purchase_price") is None or Decimal(str(r["purchase_price"])) < 0:
            return "purchase_price < 0 or NULL"
        if r.get("min_stock") is None or Decimal(str(r["min_stock"])) < 0:
            return "min_stock < 0 or NULL"
        if r.get("is_active") is None:
            return "is_active is NULL"
        return None

    if table == "suppliers":
        if not r.get("name"):
            return "name is empty"
        inn = r.get("inn")
        if inn is not None and not re.match(r"^[0-9]{10,12}$", str(inn)):
            return "invalid inn"
        if r.get("is_active") is None:
            return "is_active is NULL"
        return None

    if table == "warehouses":
        if not r.get("code"):
            return "code is empty"
        if not r.get("name"):
            return "name is empty"
        if r.get("is_active") is None:
            return "is_active is NULL"
        return None

    return None


# ---------------------------------------------------------------------------
# SCD2 загрузка измерения
# ---------------------------------------------------------------------------
def load_dimension_scd2(
    ch,
    db: Database,
    dwh_batch_id: uuid.UUID,
    table_name: str,
    staged_rows: list[dict],
    *,
    known_category_ids: Optional[set[int]] = None,
) -> tuple[int, int, set[int]]:
    cfg = DIM_CONFIG[table_name]
    id_col = cfg["id_col"]
    attrs = cfg["attrs"]
    source_id_col = cfg["source_id"]

    # Текущие последние версии из ClickHouse
    existing_sql = f"""
        SELECT {id_col}, {', '.join(attrs)}, version
          FROM dwh.dim_{table_name}
         ORDER BY {id_col} ASC, version DESC
         LIMIT 1 BY {id_col}
    """
    res = ch.query(existing_sql)
    existing: dict[int, tuple[tuple, int]] = {}
    for row in res.result_rows:
        rid = int(row[0])
        vals = tuple(row[1:-1])
        ver = int(row[-1])
        existing[rid] = (vals, ver)

    # Дедупликация внутри staging-батча по id (оставляем max modified_at)
    by_id: dict[int, dict] = {}
    rejected = 0
    for r in staged_rows:
        sid = r.get(source_id_col)
        if sid is None:
            reason = validate_dim_row(
                table_name, r,
                known_category_ids=known_category_ids,
            ) or "id is NULL"
            add_to_quarantine(db, str(dwh_batch_id), table_name, None, r, reason)
            rejected += 1
            continue
        rid = int(sid)
        prev = by_id.get(rid)
        if prev is None:
            by_id[rid] = r
        else:
            if _dt_key(r) >= _dt_key(prev):
                add_to_quarantine(
                    db, str(dwh_batch_id), table_name, rid, prev,
                    "duplicate id in staging batch (older modified_at)",
                )
                rejected += 1
                by_id[rid] = r
            else:
                add_to_quarantine(
                    db, str(dwh_batch_id), table_name, rid, r,
                    "duplicate id in staging batch (older modified_at)",
                )
                rejected += 1

    # Множество id для проверки parent_id у categories
    known_ids = set(existing.keys()) | set(by_id.keys())
    if table_name == "categories":
        known_category_ids = known_ids

    loaded = 0
    loaded_ids: set[int] = set()
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    to_insert: list[list[Any]] = []
    for rid, r in by_id.items():
        reason = validate_dim_row(
            table_name, r,
            known_ids=known_ids,
            known_category_ids=known_category_ids,
        )
        if reason:
            add_to_quarantine(db, str(dwh_batch_id), table_name, rid, r, reason)
            rejected += 1
            continue

        vals = tuple(_norm_attr(a, r.get(a)) for a in attrs)
        if rid in existing:
            old_vals, old_ver = existing[rid]
            if old_vals == vals:
                loaded_ids.add(rid)
                continue
            version = old_ver + 1
        else:
            version = 1

        valid_from = _to_dt(r.get(cfg["date_src"]) or r.get("created_at")) or now

        row_vals = [rid] + list(vals) + [version, valid_from, dwh_batch_id, now]
        to_insert.append(row_vals)
        loaded_ids.add(rid)

    if to_insert:
        ch.insert(
            f"dim_{table_name}",
            to_insert,
            column_names=cfg["ch_cols"],
        )
        loaded = len(to_insert)

    valid_ids = set(existing.keys()) | loaded_ids
    return loaded, rejected, valid_ids


# ---------------------------------------------------------------------------
# DQ + загрузка факта stock_movements
# ---------------------------------------------------------------------------
def validate_fact_row(
    r: dict,
    product_ids: set[int],
    warehouse_ids: set[int],
) -> Optional[str]:
    if r.get("id") is None:
        return "id is NULL"

    mt = r.get("movement_type")
    if mt not in ALLOWED_MOVEMENT_TYPES:
        return f"invalid movement_type: {mt}"

    pid = r.get("product_id")
    if pid is None:
        return "product_id is NULL"
    if int(pid) not in product_ids:
        return f"unknown product_id: {pid}"

    wid = r.get("warehouse_id")
    if wid is None:
        return "warehouse_id is NULL"
    if int(wid) not in warehouse_ids:
        return f"unknown warehouse_id: {wid}"

    qty = r.get("quantity")
    if qty is None:
        return "quantity is NULL"
    q = Decimal(str(qty))
    if q == 0:
        return "quantity = 0"
    if mt in POSITIVE_TYPES and q <= 0:
        return f"quantity <= 0 for movement_type={mt}"
    if mt in NEGATIVE_TYPES and q >= 0:
        return f"quantity >= 0 for movement_type={mt}"

    if r.get("movement_date") is None:
        return "movement_date is NULL"

    sdt = r.get("source_document_type")
    if sdt not in ALLOWED_SOURCE_DOC_TYPES:
        return f"invalid source_document_type: {sdt}"
    if r.get("source_document_id") is None:
        return "source_document_id is NULL"

    is_transfer = mt in ("TRANSFER_IN", "TRANSFER_OUT")
    if is_transfer and r.get("transfer_pair_id") is None:
        return "transfer_pair_id is NULL for transfer movement"
    if not is_transfer and r.get("transfer_pair_id") is not None:
        return "transfer_pair_id must be NULL for non-transfer"

    return None


def _existing_fact_ids(
    ch,
    ids: list[int],
    sub_chunk: int = 500,
) -> set[int]:
    """Проверяет существование movement_id в ClickHouse небольшими порциями.

    Нельзя передавать 20 000 ID одним HTTP-параметром — ClickHouse
    отклоняет слишком длинные поля (Field value too long).
    """
    if not ids:
        return set()

    existing: set[int] = set()
    for i in range(0, len(ids), sub_chunk):
        part = ids[i:i + sub_chunk]
        res = ch.query(
            "SELECT movement_id FROM dwh.fact_stock_movements "
            "WHERE movement_id IN {ids:Array(UInt64)}",
            parameters={"ids": part},
        )
        existing.update(int(r[0]) for r in res.result_rows)

    return existing


def process_fact_table(
    ch,
    db: Database,
    dwh_batch_id: uuid.UUID,
    staging_batch_ids: list[str],
    product_ids: set[int],
    warehouse_ids: set[int],
    chunk_size: int = 20000,
) -> tuple[int, int, int]:
    """Читает staging.stg_stock_movements по батчам, делает DQ и грузит факт."""
    sql = """
        SELECT id, movement_type, product_id, warehouse_id, quantity,
               movement_date, source_document_type, source_document_id,
               transfer_pair_id, comment, created_at, modified_at
          FROM staging.stg_stock_movements
         WHERE _batch_id = ANY(%s::uuid[])
         ORDER BY id
    """
    src_cols = [
        "id", "movement_type", "product_id", "warehouse_id", "quantity",
        "movement_date", "source_document_type", "source_document_id",
        "transfer_pair_id", "comment", "created_at", "modified_at",
    ]

    total_read = 0
    total_loaded = 0
    total_rejected = 0
    seen_in_batch: set[int] = set()
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    with db.conn.cursor(name="cur_stg_sm_dwh") as cur:
        cur.itersize = chunk_size
        cur.execute(sql, ([str(b) for b in staging_batch_ids],))
        while True:
            chunk = cur.fetchmany(chunk_size)
            if not chunk:
                break

            valid_rows: list[dict] = []
            for tup in chunk:
                total_read += 1
                r = dict(zip(src_cols, tup))
                mid = r.get("id")

                # Дубликаты внутри staging-батча
                if mid is not None and int(mid) in seen_in_batch:
                    add_to_quarantine(
                        db, str(dwh_batch_id), "stock_movements", mid, r,
                        "duplicate movement_id in staging batch",
                    )
                    total_rejected += 1
                    continue

                reason = validate_fact_row(r, product_ids, warehouse_ids)
                if reason:
                    add_to_quarantine(
                        db, str(dwh_batch_id), "stock_movements", mid, r, reason,
                    )
                    total_rejected += 1
                    continue

                if mid is not None:
                    seen_in_batch.add(int(mid))
                valid_rows.append(r)

            if not valid_rows:
                continue

            # Дедупликация против уже загруженных в ClickHouse (идемпотентность)
            candidate_ids = [int(r["id"]) for r in valid_rows]
            existing_ids = _existing_fact_ids(ch, candidate_ids)

            rows_to_insert: list[list[Any]] = []
            for r in valid_rows:
                mid = int(r["id"])
                if mid in existing_ids:
                    # Уже есть в факте — пропускаем (повторный ETL)
                    continue
                created_at = _to_dt(r.get("created_at")) or now
                modified_at = _to_dt(r.get("modified_at")) or created_at
                rows_to_insert.append([
                    mid,
                    r["movement_type"],
                    int(r["product_id"]),
                    int(r["warehouse_id"]),
                    _to_dec(r["quantity"], 3),
                    _to_dt(r["movement_date"]),
                    r["source_document_type"],
                    int(r["source_document_id"]),
                    None if r.get("transfer_pair_id") is None else int(r["transfer_pair_id"]),
                    None if r.get("comment") is None else str(r["comment"]),
                    created_at,
                    modified_at,
                    dwh_batch_id,
                    now,
                ])

            if rows_to_insert:
                ch.insert(
                    "fact_stock_movements",
                    rows_to_insert,
                    column_names=FACT_CH_COLS,
                )
                total_loaded += len(rows_to_insert)

    return total_read, total_loaded, total_rejected


# ---------------------------------------------------------------------------
# Поиск необработанных staging-батчей
# ---------------------------------------------------------------------------
def get_unprocessed_staging_batches(
    db: Database,
    staging_batch_ids: Optional[list[str]] = None,
) -> list[str]:
    if staging_batch_ids:
        return [str(uuid.UUID(x)) for x in staging_batch_ids]

    union_sql = "\nUNION ALL\n".join(
        f"SELECT _batch_id AS batch_id FROM staging.stg_{t}"
        for t in STAGING_TABLES
    )
    sql = f"""
        SELECT DISTINCT s.batch_id,
               COALESCE(ll.started_at, TIMESTAMPTZ '1970-01-01') AS st
          FROM ({union_sql}) s
          LEFT JOIN etl.load_log ll ON ll.batch_id = s.batch_id
          LEFT JOIN etl.dwh_loaded_staging_batches l
                 ON l.staging_batch_id = s.batch_id
         WHERE l.staging_batch_id IS NULL
         ORDER BY st, s.batch_id
    """
    rows = db.fetch(sql)
    return [str(r[0]) for r in rows]


# ---------------------------------------------------------------------------
# Оркестратор DWH-загрузки
# ---------------------------------------------------------------------------
def run_dwh_load(
    db: Database,
    ch,
    mode: str,
    staging_batch_ids: Optional[list[str]] = None,
) -> dict:
    if mode not in ("initial", "incremental"):
        raise ValueError("mode должен быть 'initial' или 'incremental'")

    ensure_dwh_tracking(db)
    db.commit()

    batches = get_unprocessed_staging_batches(db, staging_batch_ids)
    if not batches:
        return {"status": "skipped", "reason": "no unprocessed staging batches"}

    dwh_batch_str = start_batch(db, mode)
    dwh_batch_uuid = uuid.UUID(dwh_batch_str)

    total_read = 0
    total_loaded = 0
    total_rejected = 0

    try:
        # 1. Измерения (SCD2) в порядке load_order: categories -> products -> suppliers -> warehouses
        dim_ids: dict[str, set[int]] = {}
        for contract in dimension_tables():
            t = contract.table
            staged = fetch_rows_dict(
                db,
                f"SELECT * FROM staging.stg_{t} WHERE _batch_id = ANY(%s::uuid[])",
                ([str(b) for b in batches],),
            )
            loaded, rejected, valid_ids = load_dimension_scd2(
                ch, db, dwh_batch_uuid, t, staged,
                known_category_ids=dim_ids.get("categories"),
            )
            total_read += len(staged)
            total_loaded += loaded
            total_rejected += rejected
            dim_ids[t] = valid_ids

        # 2. Факт движений
        fact_read, fact_loaded, fact_rejected = process_fact_table(
            ch, db, dwh_batch_uuid, batches,
            product_ids=dim_ids.get("products", set()),
            warehouse_ids=dim_ids.get("warehouses", set()),
        )
        total_read += fact_read
        total_loaded += fact_loaded
        total_rejected += fact_rejected

        status = "success" if total_rejected == 0 else "partial"
        finish_batch(
            db, dwh_batch_str, status,
            rows_read=total_read,
            rows_loaded=total_loaded,
            rows_rejected=total_rejected,
        )

        # Фиксируем, какие staging-батчи загружены
        with db.conn.cursor() as cur:
            for sb in batches:
                cur.execute(
                    """
                    INSERT INTO etl.dwh_loaded_staging_batches
                        (staging_batch_id, dwh_batch_id)
                    VALUES (%s, %s)
                    ON CONFLICT (staging_batch_id) DO NOTHING
                    """,
                    (sb, dwh_batch_str),
                )

        db.commit()
        return {
            "status": status,
            "dwh_batch_id": dwh_batch_str,
            "staging_batches": batches,
            "rows_read": total_read,
            "rows_loaded": total_loaded,
            "rows_rejected": total_rejected,
        }

    except Exception as exc:
        db.rollback()
        try:
            fail_id = start_batch(db, mode)
            finish_batch(
                db, fail_id, "failed",
                rows_read=total_read,
                rows_loaded=total_loaded,
                rows_rejected=total_rejected,
                error_message=str(exc)[:2000],
            )
            db.commit()
        except Exception:
            db.rollback()
        raise