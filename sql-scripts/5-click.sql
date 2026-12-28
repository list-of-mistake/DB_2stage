CREATE TABLE dwh.fact_stock_movements
(
    movement_id           UInt64,
    movement_type         LowCardinality(String),
    product_id            UInt64,
    warehouse_id          UInt64,
    quantity              Decimal64(3),
    movement_date         DateTime,
    source_document_type  LowCardinality(String),
    source_document_id    UInt64,
    transfer_pair_id      Nullable(UInt64),
    comment               Nullable(String),
    created_at            DateTime,
    modified_at           DateTime,
    _batch_id             UUID,
    _loaded_at            DateTime
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(movement_date)
ORDER BY (warehouse_id, product_id, movement_date, movement_id)
SETTINGS index_granularity = 8192;

-- Товары
CREATE TABLE dwh.dim_products
(
    product_id        UInt64,
    sku               String,
    name              String,
    category_id       UInt64,
    unit              LowCardinality(String),
    purchase_price    Decimal64(2),
    min_stock         Decimal64(3),
    is_active         UInt8,
    version           UInt32,
    valid_from        DateTime,
    row_hash          UInt64 MATERIALIZED cityHash64(sku, name, category_id, unit, purchase_price, min_stock, is_active),
    _batch_id         UUID,
    _loaded_at        DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (product_id, version);

-- Категории
CREATE TABLE dwh.dim_categories
(
    category_id       UInt64,
    name              String,
    parent_id         Nullable(UInt64),
    description       Nullable(String),
    version           UInt32,
    valid_from        DateTime,
    row_hash          UInt64 MATERIALIZED cityHash64(name, parent_id, description),
    _batch_id         UUID,
    _loaded_at        DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (category_id, version);

-- Поставщики
CREATE TABLE dwh.dim_suppliers
(
    supplier_id       UInt64,
    name              String,
    inn               Nullable(String),
    contact_email     Nullable(String),
    contact_phone     Nullable(String),
    address           Nullable(String),
    is_active         UInt8,
    version           UInt32,
    valid_from        DateTime,
    row_hash          UInt64 MATERIALIZED cityHash64(name, inn, contact_email, contact_phone, address, is_active),
    _batch_id         UUID,
    _loaded_at        DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (supplier_id, version);

-- Склады
CREATE TABLE dwh.dim_warehouses
(
    warehouse_id      UInt64,
    code              String,
    name              String,
    address           Nullable(String),
    is_active         UInt8,
    version           UInt32,
    valid_from        DateTime,
    row_hash          UInt64 MATERIALIZED cityHash64(code, name, address, is_active),
    _batch_id         UUID,
    _loaded_at        DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (warehouse_id, version);


CREATE TABLE dwh.dim_categories
(
    category_id       UInt64,
    name              String,
    parent_id         Nullable(UInt64),
    description       Nullable(String),
    version           UInt32,
    valid_from        DateTime,
    row_hash          UInt64 MATERIALIZED cityHash64(
                          name,
                          ifNull(parent_id, 0),
                          ifNull(description, '')
                      ),
    _batch_id         UUID,
    _loaded_at        DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (category_id, version);

CREATE TABLE dwh.dim_suppliers
(
    supplier_id       UInt64,
    name              String,
    inn               Nullable(String),
    contact_email     Nullable(String),
    contact_phone     Nullable(String),
    address           Nullable(String),
    is_active         UInt8,
    version           UInt32,
    valid_from        DateTime,
    row_hash          UInt64 MATERIALIZED cityHash64(
                          name,
                          ifNull(inn, ''),
                          ifNull(contact_email, ''),
                          ifNull(contact_phone, ''),
                          ifNull(address, ''),
                          is_active
                      ),
    _batch_id         UUID,
    _loaded_at        DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (supplier_id, version);

CREATE TABLE dwh.dim_warehouses
(
    warehouse_id      UInt64,
    code              String,
    name              String,
    address           Nullable(String),
    is_active         UInt8,
    version           UInt32,
    valid_from        DateTime,
    row_hash          UInt64 MATERIALIZED cityHash64(
                          code,
                          name,
                          ifNull(address, ''),
                          is_active
                      ),
    _batch_id         UUID,
    _loaded_at        DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (warehouse_id, version);

CREATE TABLE dwh.dim_products
(
    product_id        UInt64,
    sku               String,
    name              String,
    category_id       UInt64,
    unit              LowCardinality(String),
    purchase_price    Decimal64(2),
    min_stock         Decimal64(3),
    is_active         UInt8,
    version           UInt32,
    valid_from        DateTime,
    row_hash          UInt64 MATERIALIZED cityHash64(
                          sku, name, category_id, unit,
                          purchase_price, min_stock, is_active
                      ),
    _batch_id         UUID,
    _loaded_at        DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (product_id, version);

SELECT 'dim_categories' AS tbl, count() AS cnt FROM dwh.dim_categories
UNION ALL SELECT 'dim_products', count() FROM dwh.dim_products
UNION ALL SELECT 'dim_suppliers', count() FROM dwh.dim_suppliers
UNION ALL SELECT 'dim_warehouses', count() FROM dwh.dim_warehouses
UNION ALL SELECT 'fact_stock_movements', count() FROM dwh.fact_stock_movements;