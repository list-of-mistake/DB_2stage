-- 1. Все таблицы созданы
SELECT tablename
FROM pg_tables
WHERE schemaname = 'public'
ORDER BY tablename;
-- Ожидается: categories, products, receipt_items, receipts, shipment_items,
--           shipments, stock_balances, stock_movements, suppliers, warehouses

-- 2. Все триггеры на месте
SELECT event_object_table, trigger_name
FROM information_schema.triggers
WHERE trigger_schema = 'public'
ORDER BY event_object_table, trigger_name;

-- 3. Проверка append-only: должны получить EXCEPTION
INSERT INTO public.stock_movements
    (movement_type, product_id, warehouse_id, quantity, movement_date,
     source_document_type, source_document_id)
VALUES ('ADJUSTMENT_PLUS', 1, 1, 10, now(), 'adjustment', 1);

UPDATE public.stock_movements SET comment = 'test' WHERE id = 1;
-- ERROR: stock_movements is append-only: UPDATE is not allowed...

-- 4. Проверка CHECK на знак
INSERT INTO public.stock_movements
    (movement_type, product_id, warehouse_id, quantity, movement_date,
     source_document_type, source_document_id)
VALUES ('RECEIPT', 1, 1, -5, now(), 'receipt', 1);
-- ERROR: chk_sm_quantity_sign violation

-- 5. Проверка на сбалансированность остатков
SELECT * FROM public.v_stock_balances_check;

