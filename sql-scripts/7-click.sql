CREATE OR REPLACE VIEW dwh.v_dim_categories_current AS
SELECT category_id, name, parent_id, description, version, valid_from
FROM dwh.dim_categories
ORDER BY category_id ASC, version DESC
LIMIT 1 BY category_id;

CREATE OR REPLACE VIEW dwh.v_dim_products_current AS
SELECT product_id, sku, name, category_id, unit, purchase_price, min_stock, is_active, version, valid_from
FROM dwh.dim_products
ORDER BY product_id ASC, version DESC
LIMIT 1 BY product_id;

CREATE OR REPLACE VIEW dwh.v_dim_suppliers_current AS
SELECT supplier_id, name, inn, contact_email, contact_phone, address, is_active, version, valid_from
FROM dwh.dim_suppliers
ORDER BY supplier_id ASC, version DESC
LIMIT 1 BY supplier_id;

CREATE OR REPLACE VIEW dwh.v_dim_warehouses_current AS
SELECT warehouse_id, code, name, address, is_active, version, valid_from
FROM dwh.dim_warehouses
ORDER BY warehouse_id ASC, version DESC
LIMIT 1 BY warehouse_id;

CREATE TABLE IF NOT EXISTS dwh.mv_daily_turnover_agg
(
    movement_date          Date,
    warehouse_id           UInt64,
    product_id             UInt64,
    receipt_qty            Decimal64(3),
    shipment_qty           Decimal64(3),
    adjustment_plus_qty    Decimal64(3),
    adjustment_minus_qty   Decimal64(3),
    transfer_in_qty        Decimal64(3),
    transfer_out_qty       Decimal64(3),
    movements_cnt          UInt64
)
ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(movement_date)
ORDER BY (movement_date, warehouse_id, product_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_daily_turnover_mv
TO dwh.mv_daily_turnover_agg
AS
SELECT
    toDate(movement_date) AS movement_date,
    warehouse_id,
    product_id,
    sumIf(quantity, movement_type = 'RECEIPT') AS receipt_qty,
    abs(sumIf(quantity, movement_type = 'SHIPMENT')) AS shipment_qty,
    sumIf(quantity, movement_type = 'ADJUSTMENT_PLUS') AS adjustment_plus_qty,
    abs(sumIf(quantity, movement_type = 'ADJUSTMENT_MINUS')) AS adjustment_minus_qty,
    sumIf(quantity, movement_type = 'TRANSFER_IN') AS transfer_in_qty,
    abs(sumIf(quantity, movement_type = 'TRANSFER_OUT')) AS transfer_out_qty,
    count() AS movements_cnt
FROM dwh.fact_stock_movements
GROUP BY movement_date, warehouse_id, product_id;

INSERT INTO dwh.mv_daily_turnover_agg
SELECT
    toDate(movement_date) AS movement_date,
    warehouse_id,
    product_id,
    sumIf(quantity, movement_type = 'RECEIPT') AS receipt_qty,
    abs(sumIf(quantity, movement_type = 'SHIPMENT')) AS shipment_qty,
    sumIf(quantity, movement_type = 'ADJUSTMENT_PLUS') AS adjustment_plus_qty,
    abs(sumIf(quantity, movement_type = 'ADJUSTMENT_MINUS')) AS adjustment_minus_qty,
    sumIf(quantity, movement_type = 'TRANSFER_IN') AS transfer_in_qty,
    abs(sumIf(quantity, movement_type = 'TRANSFER_OUT')) AS transfer_out_qty,
    count() AS movements_cnt
FROM dwh.fact_stock_movements
GROUP BY movement_date, warehouse_id, product_id;

SELECT count(), sum(movements_cnt), sum(receipt_qty), sum(shipment_qty)
FROM dwh.mv_daily_turnover_agg;

CREATE TABLE IF NOT EXISTS dwh.mart_stock_balances
(
    warehouse_id     UInt64,
    product_id       UInt64,
    quantity         Decimal64(3),
    min_stock        Decimal64(3),
    is_below_min     UInt8,
    is_negative      UInt8,
    updated_at       DateTime
)
ENGINE = MergeTree
ORDER BY (warehouse_id, product_id);

CREATE TABLE IF NOT EXISTS dwh.mart_low_stock
(
    warehouse_id     UInt64,
    warehouse_code   String,
    warehouse_name   String,
    product_id       UInt64,
    sku              String,
    product_name     String,
    category_id      UInt64,
    category_name    String,
    quantity         Decimal64(3),
    min_stock        Decimal64(3),
    deficit_qty      Decimal64(3),
    is_negative      UInt8,
    updated_at       DateTime
)
ENGINE = MergeTree
ORDER BY (warehouse_id, product_id);

CREATE TABLE IF NOT EXISTS dwh.mart_category_monthly_summary
(
    month            Date,
    warehouse_id     UInt64,
    category_id      UInt64,
    total_in_qty     Decimal64(3),
    total_out_qty    Decimal64(3),
    net_qty          Decimal64(3),
    value_delta      Decimal64(2),
    movements_cnt    UInt64,
    updated_at       DateTime
)
ENGINE = MergeTree
PARTITION BY toYear(month)
ORDER BY (month, warehouse_id, category_id);


SELECT 'mart_stock_balances' AS tbl, count() AS cnt FROM dwh.mart_stock_balances
UNION ALL SELECT 'mart_low_stock', count() FROM dwh.mart_low_stock
UNION ALL SELECT 'mart_category_monthly_summary', count() FROM dwh.mart_category_monthly_summary
UNION ALL SELECT 'mv_daily_turnover_agg', count() FROM dwh.mv_daily_turnover_agg;

-- Пример чтения витрин
SELECT * FROM dwh.mart_low_stock ORDER BY deficit_qty DESC LIMIT 10;
SELECT * FROM dwh.mart_category_monthly_summary ORDER BY month DESC, total_out_qty DESC LIMIT 10;
SELECT * FROM dwh.mv_daily_turnover_agg ORDER BY movement_date DESC LIMIT 10;