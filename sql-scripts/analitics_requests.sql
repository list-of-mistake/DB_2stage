-- 1 Сводка оборота по складам (приход / отгрузка / корректировки)
SELECT
    warehouse_id,
    sum(receipt_qty)          AS total_receipt,
    sum(shipment_qty)         AS total_shipment,
    sum(adjustment_plus_qty)  AS adj_plus,
    sum(adjustment_minus_qty) AS adj_minus,
    sum(receipt_qty) + sum(transfer_in_qty) + sum(adjustment_plus_qty)
      - sum(shipment_qty) - sum(transfer_out_qty) - sum(adjustment_minus_qty) AS net_qty,
    sum(movements_cnt)        AS movements_cnt
FROM dwh.mv_daily_turnover_agg
GROUP BY warehouse_id
ORDER BY total_shipment DESC;

-- 2 Топ-10 товаров по объёму поступлений за всё время
SELECT
    f.product_id,
    p.sku,
    p.name AS product_name,
    c.name AS category_name,
    sumIf(f.quantity, f.movement_type = 'RECEIPT') AS receipt_qty
FROM dwh.fact_stock_movements f
LEFT JOIN dwh.v_dim_products_current p ON p.product_id = f.product_id
LEFT JOIN dwh.v_dim_categories_current c ON c.category_id = p.category_id
WHERE f.movement_type = 'RECEIPT'
GROUP BY f.product_id, p.sku, p.name, c.name
ORDER BY receipt_qty DESC
LIMIT 10;

-- 3 Топ-10 товаров по отгрузкам и доля от общего объёма отгрузок
WITH totals AS (
    SELECT sum(abs(quantity)) AS grand_total
    FROM dwh.fact_stock_movements
    WHERE movement_type = 'SHIPMENT'
)
SELECT
    f.product_id,
    p.sku,
    p.name AS product_name,
    abs(sum(f.quantity)) AS shipment_qty,
    round(100.0 * abs(sum(f.quantity)) / (SELECT grand_total FROM totals), 2) AS share_pct
FROM dwh.fact_stock_movements f
LEFT JOIN dwh.v_dim_products_current p ON p.product_id = f.product_id
WHERE f.movement_type = 'SHIPMENT'
GROUP BY f.product_id, p.sku, p.name
ORDER BY shipment_qty DESC
LIMIT 10;

-- 4 Накопительный итог (running total) дневного чистого движения по складу Оконная sum() OVER

WITH daily AS (
    SELECT
        warehouse_id,
        movement_date,
        sum(receipt_qty) + sum(transfer_in_qty) + sum(adjustment_plus_qty)
        - sum(shipment_qty) - sum(transfer_out_qty) - sum(adjustment_minus_qty) AS daily_net
    FROM dwh.mv_daily_turnover_agg
    GROUP BY warehouse_id, movement_date
)
SELECT
    warehouse_id,
    movement_date,
    daily_net,
    sum(daily_net) OVER (
        PARTITION BY warehouse_id
        ORDER BY movement_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_net
FROM daily
ORDER BY warehouse_id, movement_date
LIMIT 100;

-- 5 Скользящее среднее отгрузок за 7 дней по топ-товару Оконная avg() OVER
WITH top_product AS (
    SELECT product_id
    FROM dwh.fact_stock_movements
    WHERE movement_type = 'SHIPMENT'
    GROUP BY product_id
    ORDER BY abs(sum(quantity)) DESC
    LIMIT 1
),
daily_ship AS (
    SELECT
        f.product_id,
        toDate(f.movement_date) AS dt,
        abs(sum(f.quantity))    AS shipment_qty
    FROM dwh.fact_stock_movements f
    WHERE f.movement_type = 'SHIPMENT'
      AND f.product_id IN (SELECT product_id FROM top_product)
    GROUP BY f.product_id, dt
)
SELECT
    product_id,
    dt,
    shipment_qty,
    round(avg(shipment_qty) OVER (
        PARTITION BY product_id
        ORDER BY dt
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 2) AS ma_7d
FROM daily_ship
ORDER BY dt
LIMIT 200;

-- 6 Рейтинг товаров внутри категории по объёму отгрузок (ABC-ранжирование) Оконная rank() OVER
SELECT
    category_id,
    category_name,
    product_id,
    sku,
    product_name,
    out_qty,
    rnk_in_category
FROM (
    SELECT
        category_id,
        category_name,
        product_id,
        sku,
        product_name,
        out_qty,
        rank() OVER (PARTITION BY category_id ORDER BY out_qty DESC) AS rnk_in_category
    FROM (
        SELECT
            p.category_id AS category_id,
            c.name        AS category_name,
            p.product_id  AS product_id,
            p.sku         AS sku,
            p.name        AS product_name,
            abs(sum(f.quantity)) AS out_qty
        FROM dwh.fact_stock_movements f
        INNER JOIN dwh.v_dim_products_current p
                ON p.product_id = f.product_id
        LEFT JOIN dwh.v_dim_categories_current c
               ON c.category_id = p.category_id
        WHERE f.movement_type = 'SHIPMENT'
        GROUP BY p.category_id, c.name, p.product_id, p.sku, p.name
    ) AS agg
) AS ranked
WHERE rnk_in_category <= 3
ORDER BY category_id, rnk_in_category;

-- 7 Доля каждого склада в общем объёме движений Оконная sum() OVER

WITH wh AS (
    SELECT
        f.warehouse_id,
        w.code AS warehouse_code,
        w.name AS warehouse_name,
        count() AS movements_cnt
    FROM dwh.fact_stock_movements f
    LEFT JOIN dwh.v_dim_warehouses_current w ON w.warehouse_id = f.warehouse_id
    GROUP BY f.warehouse_id, w.code, w.name
)
SELECT
    warehouse_id,
    warehouse_code,
    warehouse_name,
    movements_cnt,
    round(100.0 * movements_cnt / sum(movements_cnt) OVER (), 2) AS share_pct
FROM wh
ORDER BY movements_cnt DESC;

-- 8 ABC-анализ товаров по стоимости отгруженной продукции (накопительная доля)
WITH prod_value AS (
    SELECT
        f.product_id,
        p.sku,
        p.name AS product_name,
        abs(sum(f.quantity)) * any(p.purchase_price) AS shipment_value
    FROM dwh.fact_stock_movements f
    JOIN dwh.v_dim_products_current p ON p.product_id = f.product_id
    WHERE f.movement_type = 'SHIPMENT'
    GROUP BY f.product_id, p.sku, p.name
),
ranked AS (
    SELECT
        product_id,
        sku,
        product_name,
        toFloat64(shipment_value) AS shipment_value,
        sum(toFloat64(shipment_value)) OVER (ORDER BY shipment_value DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_value,
        sum(toFloat64(shipment_value)) OVER () AS total_value
    FROM prod_value
)
SELECT
    product_id,
    sku,
    product_name,
    round(shipment_value, 2) AS shipment_value,
    round(100.0 * cum_value / total_value, 2) AS cum_share_pct,
    multiIf(
        cum_value / total_value <= 0.8, 'A',
        cum_value / total_value <= 0.95, 'B',
        'C'
    ) AS abc_class
FROM ranked
ORDER BY shipment_value DESC
LIMIT 50;

-- 9 Товары с отрицательным остатком и топ дефицита
SELECT
    warehouse_id,
    warehouse_code,
    warehouse_name,
    product_id,
    sku,
    product_name,
    category_name,
    quantity,
    min_stock,
    deficit_qty,
    is_negative
FROM dwh.mart_low_stock
ORDER BY is_negative DESC, deficit_qty DESC
LIMIT 25;

-- 10 Месячная динамика прихода и отгрузки по складам
SELECT
    month,
    warehouse_id,
    sum(total_in_qty)  AS total_in,
    sum(total_out_qty) AS total_out,
    sum(net_qty)       AS net_qty,
    round(sum(total_out_qty) / nullIf(sum(total_in_qty), 0), 3) AS out_to_in_ratio
FROM dwh.mart_category_monthly_summary
GROUP BY month, warehouse_id
ORDER BY month DESC, warehouse_id
LIMIT 50;

-- 11 Месяц к месяцу по чистому движению склада через lag() Оконная lagInFrame() OVER
WITH monthly AS (
    SELECT
        warehouse_id,
        month,
        sum(net_qty) AS net_qty
    FROM dwh.mart_category_monthly_summary
    GROUP BY warehouse_id, month
)
SELECT
    warehouse_id,
    month,
    net_qty,
    lagInFrame(net_qty, 1, 0) OVER (
        PARTITION BY warehouse_id
        ORDER BY month
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS prev_month_net_qty,
    net_qty - lagInFrame(net_qty, 1, 0) OVER (
        PARTITION BY warehouse_id
        ORDER BY month
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS delta,
    round(
        100.0 * (net_qty - lagInFrame(net_qty, 1, 0) OVER (
            PARTITION BY warehouse_id
            ORDER BY month
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        )) / nullIf(abs(lagInFrame(net_qty, 1, 0) OVER (
            PARTITION BY warehouse_id
            ORDER BY month
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        )), 0),
        2
    ) AS mom_pct
FROM monthly
ORDER BY warehouse_id, month
LIMIT 100;

-- 12 Распределение типов движений и документов-источников

SELECT
    movement_type,
    source_document_type,
    count()             AS cnt,
    abs(sum(quantity))  AS total_abs_qty,
    round(100.0 * cnt / sum(cnt) OVER (), 2) AS share_pct
FROM dwh.fact_stock_movements
GROUP BY movement_type, source_document_type
ORDER BY cnt DESC;