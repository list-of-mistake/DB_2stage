"""Этап 10: сравнительный бенчмарк PostgreSQL (OLTP) vs ClickHouse (DWH).

Запуск:
    python benchmark.py
"""
from __future__ import annotations

import statistics
import time
from typing import Any

import clickhouse_connect
import psycopg2

PG_DSN = "postgresql://postgres:3226@localhost:5432/postgres"
CH_CONFIG = dict(
    host="localhost",
    port=8123,
    username="default",
    password="",
    database="dwh",
)

# ---------------------------------------------------------------------------
# 5 одинаковых аналитических задач + 1 архитектурная (Q6)
# ---------------------------------------------------------------------------
PG_QUERIES: dict[str, str] = {
    "Q1_movement_type_agg": """
        SELECT movement_type,
               COUNT(*)     AS cnt,
               SUM(quantity) AS qty
          FROM public.stock_movements
         GROUP BY movement_type
         ORDER BY cnt DESC
    """,
    "Q2_top10_shipments_products": """
        SELECT p.id,
               p.sku,
               p.name,
               c.name AS category_name,
               ABS(SUM(sm.quantity)) AS shipment_qty
          FROM public.stock_movements sm
          JOIN public.products   p ON p.id = sm.product_id
          JOIN public.categories c ON c.id = p.category_id
         WHERE sm.movement_type = 'SHIPMENT'
         GROUP BY p.id, p.sku, p.name, c.name
         ORDER BY shipment_qty DESC
         LIMIT 10
    """,
    "Q3_monthly_warehouse": """
        SELECT date_trunc('month', sm.movement_date)::date AS month,
               sm.warehouse_id,
               SUM(CASE WHEN sm.quantity > 0 THEN sm.quantity ELSE 0 END)     AS in_qty,
               ABS(SUM(CASE WHEN sm.quantity < 0 THEN sm.quantity ELSE 0 END)) AS out_qty,
               SUM(sm.quantity) AS net_qty
          FROM public.stock_movements sm
         GROUP BY 1, 2
         ORDER BY 1, 2
    """,
    "Q4_balances_vs_min_stock": """
        SELECT sm.warehouse_id,
               sm.product_id,
               SUM(sm.quantity) AS qty,
               p.min_stock,
               (SUM(sm.quantity) < p.min_stock) AS below_min
          FROM public.stock_movements sm
          JOIN public.products p ON p.id = sm.product_id
         GROUP BY sm.warehouse_id, sm.product_id, p.min_stock
         ORDER BY below_min DESC, qty ASC
         LIMIT 100
    """,
    "Q5_window_running_total": """
        WITH m AS (
            SELECT sm.warehouse_id,
                   date_trunc('month', sm.movement_date)::date AS month,
                   SUM(sm.quantity) AS net_qty
              FROM public.stock_movements sm
             GROUP BY sm.warehouse_id, 2
        )
        SELECT warehouse_id,
               month,
               net_qty,
               SUM(net_qty) OVER (
                   PARTITION BY warehouse_id
                   ORDER BY month
                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
               ) AS cumulative_net
          FROM m
         ORDER BY warehouse_id, month
    """,
    # Бонус: тяжёлый JOIN+агрегация по сырому ledger в PG vs витрина в CH
    "Q6_bonus_month_category_summary": """
        SELECT date_trunc('month', sm.movement_date)::date AS month,
               sm.warehouse_id,
               p.category_id,
               SUM(CASE WHEN sm.quantity > 0 THEN sm.quantity ELSE 0 END)     AS total_in,
               ABS(SUM(CASE WHEN sm.quantity < 0 THEN sm.quantity ELSE 0 END)) AS total_out,
               SUM(sm.quantity) AS net_qty,
               COUNT(*) AS movements_cnt
          FROM public.stock_movements sm
          JOIN public.products p ON p.id = sm.product_id
         GROUP BY 1, 2, 3
         ORDER BY 1, 2, 3
    """,
}

CH_QUERIES: dict[str, str] = {
    "Q1_movement_type_agg": """
        SELECT movement_type,
               count() AS cnt,
               sum(quantity) AS qty
          FROM dwh.fact_stock_movements
         GROUP BY movement_type
         ORDER BY cnt DESC
    """,
    "Q2_top10_shipments_products": """
        SELECT f.product_id AS id,
               p.sku,
               p.name,
               c.name AS category_name,
               abs(sum(f.quantity)) AS shipment_qty
          FROM dwh.fact_stock_movements f
          JOIN dwh.v_dim_products_current   p ON p.product_id = f.product_id
          LEFT JOIN dwh.v_dim_categories_current c ON c.category_id = p.category_id
         WHERE f.movement_type = 'SHIPMENT'
         GROUP BY f.product_id, p.sku, p.name, c.name
         ORDER BY shipment_qty DESC
         LIMIT 10
    """,
    "Q3_monthly_warehouse": """
        SELECT toStartOfMonth(toDate(movement_date)) AS month,
               warehouse_id,
               sumIf(quantity, quantity > 0)   AS in_qty,
               abs(sumIf(quantity, quantity < 0)) AS out_qty,
               sum(quantity) AS net_qty
          FROM dwh.fact_stock_movements
         GROUP BY month, warehouse_id
         ORDER BY month, warehouse_id
    """,
    "Q4_balances_vs_min_stock": """
        SELECT f.warehouse_id,
               f.product_id,
               sum(f.quantity) AS qty,
               any(p.min_stock) AS min_stock,
               if(sum(f.quantity) < any(p.min_stock), 1, 0) AS below_min
          FROM dwh.fact_stock_movements f
          JOIN dwh.v_dim_products_current p ON p.product_id = f.product_id
         GROUP BY f.warehouse_id, f.product_id
         ORDER BY below_min DESC, qty ASC
         LIMIT 100
    """,
    "Q5_window_running_total": """
        WITH m AS (
            SELECT warehouse_id,
                   toStartOfMonth(toDate(movement_date)) AS month,
                   sum(quantity) AS net_qty
              FROM dwh.fact_stock_movements
             GROUP BY warehouse_id, month
        )
        SELECT warehouse_id,
               month,
               net_qty,
               sum(net_qty) OVER (
                   PARTITION BY warehouse_id
                   ORDER BY month
                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
               ) AS cumulative_net
          FROM m
         ORDER BY warehouse_id, month
    """,
    # Бонус: читаем готовую витрину, а не сырой факт
    "Q6_bonus_month_category_summary": """
        SELECT month,
               warehouse_id,
               category_id,
               sum(total_in_qty)  AS total_in,
               sum(total_out_qty) AS total_out,
               sum(net_qty)       AS net_qty,
               sum(movements_cnt) AS movements_cnt
          FROM dwh.mart_category_monthly_summary
         GROUP BY month, warehouse_id, category_id
         ORDER BY month, warehouse_id, category_id
    """,
}


# ---------------------------------------------------------------------------
# Замеры
# ---------------------------------------------------------------------------
def run_pg(conn, sql: str) -> tuple[float, int]:
    with conn.cursor() as cur:
        t0 = time.perf_counter()
        cur.execute(sql)
        rows = cur.fetchall()
        elapsed = time.perf_counter() - t0
    return elapsed, len(rows)


def run_ch(client, sql: str) -> tuple[float, int]:
    t0 = time.perf_counter()
    res = client.query(sql, settings={"use_query_cache": 0})
    rows = res.result_rows
    elapsed = time.perf_counter() - t0
    return elapsed, len(rows)


def bench_pg(conn, sql: str, repeats: int) -> tuple[list[float], int]:
    times, nrows = [], 0
    for _ in range(repeats):
        t, n = run_pg(conn, sql)
        times.append(t)
        nrows = n
    return times, nrows


def bench_ch(client, sql: str, repeats: int) -> tuple[list[float], int]:
    times, nrows = [], 0
    for _ in range(repeats):
        t, n = run_ch(client, sql)
        times.append(t)
        nrows = n
    return times, nrows


def fmt_ms(sec: float) -> str:
    return f"{sec * 1000:9.2f}"


def main() -> None:
    pg = psycopg2.connect(PG_DSN)
    pg.autocommit = True
    ch = clickhouse_connect.get_client(**CH_CONFIG)

    # Проверка объёмов
    with pg.cursor() as cur:
        cur.execute("SELECT count(*) FROM public.stock_movements")
        pg_cnt = cur.fetchone()[0]
    ch_cnt = ch.query("SELECT count() FROM dwh.fact_stock_movements").result_rows[0][0]
    print(f"PG stock_movements: {pg_cnt:,} строк")
    print(f"CH fact_stock_movements: {ch_cnt:,} строк")
    if pg_cnt != ch_cnt:
        print("  [примечание] разница из-за тестовой строки 9990003 (сценарий 9.4)")

    print("\n=== Прогрев (1 прогон каждого запроса) ===")
    for name in PG_QUERIES:
        run_pg(pg, PG_QUERIES[name])
        run_ch(ch, CH_QUERIES[name])
    print("OK\n")

    repeats = 3
    print(f"Замер: медиана из {repeats} прогонов, мс\n")
    header = (
        f"{'Запрос':32s} {'PG median':>10s} {'CH median':>10s} "
        f"{'ускорение':>10s} {'строк PG/CH':>15s}"
    )
    print(header)
    print("-" * len(header))

    results: list[dict[str, Any]] = []

    for name in PG_QUERIES:
        pg_times, pg_rows = bench_pg(pg, PG_QUERIES[name], repeats)
        ch_times, ch_rows = bench_ch(ch, CH_QUERIES[name], repeats)

        pg_med = statistics.median(pg_times)
        ch_med = statistics.median(ch_times)
        speedup = pg_med / ch_med if ch_med > 0 else float("inf")

        results.append(
            {
                "query": name,
                "pg_median_s": pg_med,
                "ch_median_s": ch_med,
                "speedup": speedup,
                "pg_rows": pg_rows,
                "ch_rows": ch_rows,
            }
        )

        print(
            f"{name:32s} {fmt_ms(pg_med):>10s} {fmt_ms(ch_med):>10s} "
            f"{speedup:>9.2f}x {pg_rows:>6d} / {ch_rows:<6d}"
        )

    print("\n=== Сводка для отчёта (медианы) ===")
    for r in results:
        print(
            f"{r['query']:32s} | PG {r['pg_median_s']*1000:8.2f} ms "
            f"| CH {r['ch_median_s']*1000:8.2f} ms "
            f"| x{r['speedup']:.2f}"
        )

    pg.close()
    ch.close()


if __name__ == "__main__":
    main()