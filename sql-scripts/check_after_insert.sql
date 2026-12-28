-- 1. Общий объём
SELECT movement_type, COUNT(*), SUM(quantity)
FROM stock_movements
GROUP BY movement_type ORDER BY 1;

-- 2. Диапазон дат
SELECT MIN(movement_date), MAX(movement_date) FROM stock_movements;

-- 3. Остатки (должны быть неотрицательными)
SELECT COUNT(*) FROM stock_balances WHERE quantity < 0;

-- 4. Трансферы парные
SELECT COUNT(*) FROM stock_movements
WHERE movement_type = 'TRANSFER_OUT'
  AND transfer_pair_id NOT IN (SELECT id FROM stock_movements WHERE movement_type = 'TRANSFER_IN');
-- 0 — OK

-- 5. Изменения для SCD2 (modified_at > created_at)
SELECT 'products' AS t, COUNT(*) FROM products WHERE modified_at > created_at
UNION ALL
SELECT 'suppliers', COUNT(*) FROM suppliers WHERE modified_at > created_at;
-- после incremental > 0
