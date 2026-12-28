SELECT 'fact_stock_movements' AS tbl, count() AS cnt FROM dwh.fact_stock_movements
UNION ALL SELECT 'dim_products', count() FROM dwh.dim_products
UNION ALL SELECT 'mv_daily_turnover_agg', count() FROM dwh.mv_daily_turnover_agg;

-- SCD2: у товара 415 должна появиться версия 2 с новой ценой
SELECT product_id, purchase_price, version, valid_from
FROM dwh.dim_products
WHERE product_id = 415
ORDER BY version;

-- Факт: +1 строка
SELECT count() FROM dwh.fact_stock_movements;          -- ожидаем 966 089
SELECT * FROM dwh.fact_stock_movements WHERE movement_id = (
    SELECT max(movement_id) FROM dwh.fact_stock_movements
);

-- MV: агрегат по сегодняшнему дню пополнился автоматически
SELECT sum(movements_cnt) FROM dwh.mv_daily_turnover_agg;  -- ожидаем 966 089


SELECT quantity FROM dwh.mart_stock_balances
WHERE warehouse_id = 1 AND product_id = 415;
-- остаток должен увеличиться на 5

SELECT count() FROM dwh.fact_stock_movements WHERE movement_id IN (9990001, 9990002);
-- ожидаем 0

SELECT count() AS ch_cnt, sum(quantity) AS ch_qty
FROM dwh.fact_stock_movements;

SELECT sum(quantity) AS ch_mart_balance FROM dwh.mart_stock_balances;
SELECT sum(quantity) AS ch_fact_balance FROM dwh.fact_stock_movements;

SELECT
    (SELECT sum(movements_cnt) FROM dwh.mv_daily_turnover_agg) AS mv_cnt,
    (SELECT count() FROM dwh.fact_stock_movements)             AS fact_cnt,
    mv_cnt - fact_cnt                                           AS diff;

SELECT product_id, purchase_price, version
FROM dwh.v_dim_products_current
WHERE product_id = 415;

SELECT
    sum(receipt_qty + transfer_in_qty + adjustment_plus_qty) AS in_qty,
    sum(shipment_qty + transfer_out_qty + adjustment_minus_qty) AS out_qty
FROM dwh.mv_daily_turnover_agg
WHERE warehouse_id = 1;

SELECT
    (SELECT sum(quantity) FROM dwh.mart_stock_balances) AS mart_balance,
    (SELECT sum(quantity) FROM dwh.fact_stock_movements) AS fact_balance;