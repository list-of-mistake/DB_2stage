-- Изменение атрибута (триггер сам обновит modified_at)
UPDATE public.products
SET purchase_price = purchase_price + 10
WHERE id = 415;

-- Новое движение (append-only; триггер обновит stock_balances)
INSERT INTO public.stock_movements
    (movement_type, product_id, warehouse_id, quantity, movement_date,
     source_document_type, source_document_id, comment)
VALUES
    ('ADJUSTMENT_PLUS', 415, 1, 5, now(), 'adjustment', 999999, 'test incremental');

-- Регистрируем батч
INSERT INTO etl.load_log (batch_id, mode, status)
VALUES ('11111111-1111-1111-1111-111111111111', 'incremental', 'running');

-- Битые строки:
-- 1) отрицательное quantity для RECEIPT
-- 2) несуществующий product_id
INSERT INTO staging.stg_stock_movements
    (id, movement_type, product_id, warehouse_id, quantity, movement_date,
     source_document_type, source_document_id, transfer_pair_id, comment,
     created_at, modified_at, _batch_id)
VALUES
    (9990001, 'RECEIPT', 415, 1, -5, now(), 'receipt', 1, NULL, 'bad qty',
     now(), now(), '11111111-1111-1111-1111-111111111111'),
    (9990002, 'RECEIPT', 8888888, 1, 10, now(), 'receipt', 1, NULL, 'bad fk',
     now(), now(), '11111111-1111-1111-1111-111111111111');

SELECT source_table, source_id, reject_reason, raw_data
FROM etl.quarantine
WHERE batch_id = (
    SELECT batch_id FROM etl.load_log
    ORDER BY started_at DESC LIMIT 1
);

INSERT INTO etl.load_log (batch_id, mode, status)
VALUES ('22222222-2222-2222-2222-222222222222', 'incremental', 'running');

INSERT INTO staging.stg_stock_movements
    (id, movement_type, product_id, warehouse_id, quantity, movement_date,
     source_document_type, source_document_id, transfer_pair_id, comment,
     created_at, modified_at, _batch_id)
VALUES
    (9990003, 'ADJUSTMENT_PLUS', 415, 1, 3, now(), 'adjustment', 999998, NULL, 'for fail test',
     now(), now(), '22222222-2222-2222-2222-222222222222');

SELECT batch_id, status, mode, rows_read, rows_loaded, rows_rejected, error_message
FROM etl.load_log
ORDER BY started_at DESC
LIMIT 3;

SELECT count(*) AS oltp_cnt, sum(quantity) AS oltp_qty
FROM public.stock_movements;

SELECT count(*) AS ch_valid_target_cnt
FROM staging.stg_stock_movements
WHERE id NOT IN (9990001, 9990002);  -- исключаем строки из карантина

SELECT sum(quantity) AS pg_total_balance FROM public.stock_balances;

SELECT id, purchase_price FROM public.products WHERE id = 415;

SELECT
    sum(CASE WHEN quantity > 0 THEN quantity ELSE 0 END) AS in_qty,
    abs(sum(CASE WHEN quantity < 0 THEN quantity ELSE 0 END)) AS out_qty
FROM public.stock_movements
WHERE warehouse_id = 1;