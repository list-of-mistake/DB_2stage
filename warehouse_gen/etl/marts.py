"""Этап 7: наполнение витрин (mart_*) в ClickHouse."""
from __future__ import annotations

from typing import Optional


def refresh_stock_balances(ch) -> int:
    ch.command("TRUNCATE TABLE dwh.mart_stock_balances")
    sql = """
        INSERT INTO dwh.mart_stock_balances
        SELECT
            f.warehouse_id,
            f.product_id,
            sum(f.quantity) AS quantity,
            ifNull(argMax(p.min_stock, p.version), 0) AS min_stock,
            if(sum(f.quantity) < ifNull(argMax(p.min_stock, p.version), 0), 1, 0) AS is_below_min,
            if(sum(f.quantity) < 0, 1, 0) AS is_negative,
            now() AS updated_at
        FROM dwh.fact_stock_movements f
        LEFT JOIN (
            SELECT product_id, min_stock, version
            FROM dwh.dim_products
            ORDER BY product_id ASC, version DESC
            LIMIT 1 BY product_id
        ) p ON p.product_id = f.product_id
        GROUP BY f.warehouse_id, f.product_id
    """
    ch.command(sql)
    res = ch.query("SELECT count() FROM dwh.mart_stock_balances")
    return int(res.result_rows[0][0])


def refresh_low_stock(ch) -> int:
    ch.command("TRUNCATE TABLE dwh.mart_low_stock")
    sql = """
        INSERT INTO dwh.mart_low_stock
        SELECT
            b.warehouse_id,
            w.code AS warehouse_code,
            w.name AS warehouse_name,
            b.product_id,
            p.sku,
            p.name AS product_name,
            p.category_id,
            c.name AS category_name,
            b.quantity,
            b.min_stock,
            b.min_stock - b.quantity AS deficit_qty,
            b.is_negative,
            now() AS updated_at
        FROM dwh.mart_stock_balances b
        LEFT JOIN (
            SELECT warehouse_id, code, name, version
            FROM dwh.dim_warehouses
            ORDER BY warehouse_id ASC, version DESC
            LIMIT 1 BY warehouse_id
        ) w ON w.warehouse_id = b.warehouse_id
        LEFT JOIN (
            SELECT product_id, sku, name, category_id, version
            FROM dwh.dim_products
            ORDER BY product_id ASC, version DESC
            LIMIT 1 BY product_id
        ) p ON p.product_id = b.product_id
        LEFT JOIN (
            SELECT category_id, name, version
            FROM dwh.dim_categories
            ORDER BY category_id ASC, version DESC
            LIMIT 1 BY category_id
        ) c ON c.category_id = p.category_id
        WHERE b.is_below_min = 1 OR b.is_negative = 1
    """
    ch.command(sql)
    res = ch.query("SELECT count() FROM dwh.mart_low_stock")
    return int(res.result_rows[0][0])


def refresh_category_monthly_summary(ch) -> int:
    ch.command("TRUNCATE TABLE dwh.mart_category_monthly_summary")
    sql = """
        INSERT INTO dwh.mart_category_monthly_summary
        SELECT
            toStartOfMonth(toDate(f.movement_date)) AS month,
            f.warehouse_id,
            p.category_id,
            sumIf(f.quantity, f.quantity > 0) AS total_in_qty,
            abs(sumIf(f.quantity, f.quantity < 0)) AS total_out_qty,
            sum(f.quantity) AS net_qty,
            toDecimal64(sum(f.quantity * p.purchase_price), 2) AS value_delta,
            count() AS movements_cnt,
            now() AS updated_at
        FROM dwh.fact_stock_movements f
        INNER JOIN (
            SELECT product_id, category_id, purchase_price, version
            FROM dwh.dim_products
            ORDER BY product_id ASC, version DESC
            LIMIT 1 BY product_id
        ) p ON p.product_id = f.product_id
        GROUP BY month, f.warehouse_id, p.category_id
    """
    ch.command(sql)
    res = ch.query("SELECT count() FROM dwh.mart_category_monthly_summary")
    return int(res.result_rows[0][0])


def refresh_all_marts(ch) -> dict[str, int]:
    """Полное обновление всех ETL-витрин.

    Порядок важен: mart_stock_balances -> mart_low_stock.
    """
    balances = refresh_stock_balances(ch)
    low = refresh_low_stock(ch)
    monthly = refresh_category_monthly_summary(ch)
    return {
        "mart_stock_balances": balances,
        "mart_low_stock": low,
        "mart_category_monthly_summary": monthly,
    }