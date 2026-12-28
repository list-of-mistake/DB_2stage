
from dataclasses import dataclass


@dataclass(frozen=True)
class TableContract:
    """Описание одной таблицы в контракте ETL.

    Атрибуты:
        table        — имя таблицы в схеме public OLTP-базы.
        wm_column    — колонка, по которой работает watermark
                       ('modified_at' для справочников/документов,
                        'id' для append-only фактов).
        wm_type      — тип значения watermark: 'timestamp' или 'bigint'.
                       Определяет, какую ветку advance_watermark вызывать.
        extract_freq — частота извлечения ('daily' | '15min').
                       Используется только для документации и расписания;
                       watermark работает при любой частоте.
        load_order   — порядок загрузки. Справочники раньше фактов,
                       чтобы в DWH к моменту загрузки факта уже были
                       актуальные измерения.
        is_dimension — True для справочников (products, suppliers, ...);
                       на этапе 6 для них применяется SCD2.
        description  — человекочитаемое описание для отчёта.
    """
    table: str
    wm_column: str
    wm_type: str            # 'timestamp' | 'bigint'
    extract_freq: str       # 'daily' | '15min'
    load_order: int
    is_dimension: bool
    description: str


# ---------------------------------------------------------------------------
# Контракт. Порядок в кортеже не важен — сортировка по load_order
# выполняется ниже (CONTRACTS_BY_LOAD_ORDER).
# ---------------------------------------------------------------------------
CONTRACTS: tuple[TableContract, ...] = (
    # ---- Справочники (класс A): watermark по modified_at, SCD2 ----
    TableContract(
        table="categories",
        wm_column="modified_at",
        wm_type="timestamp",
        extract_freq="daily",
        load_order=10,
        is_dimension=True,
        description="Категории товаров (иерархия)",
    ),
    TableContract(
        table="products",
        wm_column="modified_at",
        wm_type="timestamp",
        extract_freq="daily",
        load_order=20,
        is_dimension=True,
        description="Справочник товаров; SCD2 по purchase_price, is_active",
    ),
    TableContract(
        table="suppliers",
        wm_column="modified_at",
        wm_type="timestamp",
        extract_freq="daily",
        load_order=30,
        is_dimension=True,
        description="Поставщики; SCD2 по контактным данным",
    ),
    TableContract(
        table="warehouses",
        wm_column="modified_at",
        wm_type="timestamp",
        extract_freq="daily",
        load_order=40,
        is_dimension=True,
        description="Склады",
    ),

    # ---- Документы (класс B): watermark по modified_at ----
    TableContract(
        table="receipts",
        wm_column="modified_at",
        wm_type="timestamp",
        extract_freq="15min",
        load_order=50,
        is_dimension=False,
        description="Шапки поступлений (меняется status)",
    ),
    TableContract(
        table="receipt_items",
        wm_column="modified_at",
        wm_type="timestamp",
        extract_freq="15min",
        load_order=60,
        is_dimension=False,
        description="Строки поступлений",
    ),
    TableContract(
        table="shipments",
        wm_column="modified_at",
        wm_type="timestamp",
        extract_freq="15min",
        load_order=70,
        is_dimension=False,
        description="Шапки отгрузок (меняется status)",
    ),
    TableContract(
        table="shipment_items",
        wm_column="modified_at",
        wm_type="timestamp",
        extract_freq="15min",
        load_order=80,
        is_dimension=False,
        description="Строки отгрузок",
    ),

    # ---- Append-only факты (класс C): watermark по id ----
    TableContract(
        table="stock_movements",
        wm_column="id",
        wm_type="bigint",
        extract_freq="15min",
        load_order=90,
        is_dimension=False,
        description="Append-only факт движений; high-water mark по id",
    ),
)


# Индексы для быстрого доступа
CONTRACT_BY_NAME: dict[str, TableContract] = {c.table: c for c in CONTRACTS}
CONTRACTS_BY_LOAD_ORDER: tuple[TableContract, ...] = tuple(
    sorted(CONTRACTS, key=lambda c: c.load_order)
)


def get_contract(table_name: str) -> TableContract:
    """Возвращает контракт по имени таблицы.

    KeyError, если таблицы нет в контракте — это намеренно: ETL не должен
    молча пропускать неизвестные таблицы.
    """
    return CONTRACT_BY_NAME[table_name]


def all_table_names() -> list[str]:
    """Имена всех таблиц в порядке загрузки."""
    return [c.table for c in CONTRACTS_BY_LOAD_ORDER]


def dimension_tables() -> list[TableContract]:
    """Только справочники (is_dimension=True) в порядке загрузки."""
    return [c for c in CONTRACTS_BY_LOAD_ORDER if c.is_dimension]


def fact_tables() -> list[TableContract]:
    """Только не-справочники (is_dimension=False) в порядке загрузки."""
    return [c for c in CONTRACTS_BY_LOAD_ORDER if not c.is_dimension]

EXPECTED_TABLES = {
    "categories", "products", "suppliers", "warehouses",
    "receipts", "receipt_items", "shipments", "shipment_items",
    "stock_movements",
}
_missing = EXPECTED_TABLES - {c.table for c in CONTRACTS}
if _missing:
    raise RuntimeError(f"В контракте отсутствуют таблицы: {sorted(_missing)}")