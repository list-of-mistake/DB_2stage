SELECT datname, pg_encoding_to_char(encoding) AS server_encoding
FROM pg_database;

ALTER SYSTEM SET lc_messages = 'C';
SELECT pg_reload_conf();

SHOW lc_messages;

SELECT table_name, last_modified_at, last_source_id, updated_at
FROM etl.watermarks
ORDER BY table_name;

DROP TABLE IF EXISTS etl.watermarks;

SELECT schemaname, tablename
FROM pg_tables
WHERE schemaname IN ('etl', 'staging')
ORDER BY schemaname, tablename;


-- staging наполнен, привязан к batch_id
SELECT _batch_id, count(*) FROM staging.stg_stock_movements GROUP BY 1;
SELECT _batch_id, count(*) FROM staging.stg_products GROUP BY 1;

-- журнал
SELECT batch_id, status, mode, rows_read, rows_loaded, rows_rejected, started_at, finished_at
FROM etl.load_log ORDER BY started_at DESC;

-- карантин
SELECT id, source_table, source_id, reject_reason, raw_data
FROM etl.quarantine ORDER BY id DESC;