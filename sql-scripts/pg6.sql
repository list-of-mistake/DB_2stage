
TRUNCATE staging.stg_categories, staging.stg_products, staging.stg_suppliers,
         staging.stg_warehouses, staging.stg_receipts, staging.stg_receipt_items,
         staging.stg_shipments, staging.stg_shipment_items, staging.stg_stock_movements;

UPDATE etl.watermarks
SET last_modified_at = NULL,
    last_source_id = NULL,
    updated_at = now();

CREATE TABLE IF NOT EXISTS etl.dwh_loaded_staging_batches (
    staging_batch_id UUID PRIMARY KEY,
    dwh_batch_id     UUID NOT NULL REFERENCES etl.load_log(batch_id) ON DELETE RESTRICT,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT 'dim_categories' AS tbl, count() AS cnt FROM dwh.dim_categories
UNION ALL SELECT 'dim_products', count() FROM dwh.dim_products
UNION ALL SELECT 'dim_suppliers', count() FROM dwh.dim_suppliers
UNION ALL SELECT 'dim_warehouses', count() FROM dwh.dim_warehouses
UNION ALL SELECT 'fact_stock_movements', count() FROM dwh.fact_stock_movements;