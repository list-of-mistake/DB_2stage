-- ============================================================
-- OLTP БД «Склад»
-- ============================================================

-- Создаём БД (выполняется в default db, например postgres)
CREATE database if not EXISTS warehouse 
    WITH ENCODING = 'UTF8'
         LC_COLLATE = 'ru_RU.UTF-8'
         LC_CTYPE   = 'ru_RU.UTF-8'
         TEMPLATE   = template0;

-- c warehouse

-- Схемы:
--   public — OLTP-данные
--   staging — промежуточный слой ETL
--   etl     — журнал, watermark, quarantine
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS etl;

-- Полезные расширения
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";   -- для batch_id UUID
CREATE EXTENSION IF NOT EXISTS pgcrypto;      -- на будущее

-- ============================================================
-- Триггерная функция: обновляет modified_at при UPDATE
-- ============================================================
CREATE OR REPLACE FUNCTION public.trg_set_modified_at()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    -- Если код попытался явно поменять modified_at — перезаписываем
    NEW.modified_at := now();
    RETURN NEW;
END;
$$;

COMMENT ON FUNCTION public.trg_set_modified_at() IS
'BEFORE UPDATE триггер: выставляет modified_at = now(). Используется во всех ETL-таблицах.';


-- ============================================================
-- categories — категории товаров (иерархия)
-- ============================================================
CREATE TABLE public.categories (
    id           BIGSERIAL     PRIMARY KEY,
    name         VARCHAR(200)  NOT NULL,
    parent_id    BIGINT        REFERENCES public.categories(id) ON DELETE RESTRICT,
    description  TEXT,
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_categories_name_parent UNIQUE (name, parent_id)
);

CREATE INDEX ix_categories_parent_id ON public.categories(parent_id);
CREATE INDEX ix_categories_modified_at ON public.categories(modified_at);

CREATE TRIGGER trg_categories_modified_at
BEFORE UPDATE ON public.categories
FOR EACH ROW EXECUTE FUNCTION public.trg_set_modified_at();

-- ============================================================
-- products — товары (справочник номенклатуры)
-- ============================================================
CREATE TABLE public.products (
    id              BIGSERIAL     PRIMARY KEY,
    sku             VARCHAR(64)   NOT NULL,
    name            VARCHAR(500)  NOT NULL,
    category_id     BIGINT        NOT NULL REFERENCES public.categories(id) ON DELETE RESTRICT,
    unit            VARCHAR(16)   NOT NULL DEFAULT 'шт',
    purchase_price  NUMERIC(14,2) NOT NULL DEFAULT 0 CHECK (purchase_price >= 0),
    min_stock       NUMERIC(14,3) NOT NULL DEFAULT 0 CHECK (min_stock >= 0),
    is_active       BOOLEAN       NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_products_sku UNIQUE (sku),
    CONSTRAINT chk_products_unit CHECK (unit IN ('шт','кг','г','л','мл','м','м2','м3','упак'))
);

CREATE INDEX ix_products_category_id ON public.products(category_id);
CREATE INDEX ix_products_is_active   ON public.products(is_active) WHERE is_active = TRUE;
CREATE INDEX ix_products_modified_at ON public.products(modified_at);

CREATE TRIGGER trg_products_modified_at
BEFORE UPDATE ON public.products
FOR EACH ROW EXECUTE FUNCTION public.trg_set_modified_at();


-- ============================================================
-- suppliers — поставщики
-- ============================================================
CREATE TABLE public.suppliers (
    id             BIGSERIAL     PRIMARY KEY,
    name           VARCHAR(300)  NOT NULL,
    inn            VARCHAR(12),
    contact_email  VARCHAR(200),
    contact_phone  VARCHAR(50),
    address        TEXT,
    is_active      BOOLEAN       NOT NULL DEFAULT TRUE,
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT chk_suppliers_inn CHECK (inn IS NULL OR inn ~ '^[0-9]{10,12}$')
);

CREATE INDEX ix_suppliers_inn         ON public.suppliers(inn);
CREATE INDEX ix_suppliers_is_active   ON public.suppliers(is_active) WHERE is_active = TRUE;
CREATE INDEX ix_suppliers_modified_at ON public.suppliers(modified_at);

CREATE TRIGGER trg_suppliers_modified_at
BEFORE UPDATE ON public.suppliers
FOR EACH ROW EXECUTE FUNCTION public.trg_set_modified_at();


-- ============================================================
-- warehouses — склады
-- ============================================================
CREATE TABLE public.warehouses (
    id           BIGSERIAL     PRIMARY KEY,
    code         VARCHAR(32)   NOT NULL,
    name         VARCHAR(200)  NOT NULL,
    address      TEXT,
    is_active    BOOLEAN       NOT NULL DEFAULT TRUE,
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_warehouses_code UNIQUE (code)
);

CREATE INDEX ix_warehouses_modified_at ON public.warehouses(modified_at);

CREATE TRIGGER trg_warehouses_modified_at
BEFORE UPDATE ON public.warehouses
FOR EACH ROW EXECUTE FUNCTION public.trg_set_modified_at();


-- ============================================================
-- receipts — документы поступления (шапка)
-- ============================================================
CREATE TABLE public.receipts (
    id               BIGSERIAL     PRIMARY KEY,
    document_number  VARCHAR(64)   NOT NULL,
    supplier_id      BIGINT        NOT NULL REFERENCES public.suppliers(id)  ON DELETE RESTRICT,
    warehouse_id     BIGINT        NOT NULL REFERENCES public.warehouses(id) ON DELETE RESTRICT,
    receipt_date     DATE          NOT NULL,
    status           VARCHAR(16)   NOT NULL DEFAULT 'confirmed',
    comment          TEXT,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_receipts_document_number UNIQUE (document_number),
    CONSTRAINT chk_receipts_status CHECK (status IN ('draft','confirmed','cancelled'))
);

CREATE INDEX ix_receipts_supplier_id  ON public.receipts(supplier_id);
CREATE INDEX ix_receipts_warehouse_id ON public.receipts(warehouse_id);
CREATE INDEX ix_receipts_receipt_date ON public.receipts(receipt_date);
CREATE INDEX ix_receipts_modified_at  ON public.receipts(modified_at);

CREATE TRIGGER trg_receipts_modified_at
BEFORE UPDATE ON public.receipts
FOR EACH ROW EXECUTE FUNCTION public.trg_set_modified_at();


-- ============================================================
-- receipt_items — строки поступления
-- ============================================================
CREATE TABLE public.receipt_items (
    id           BIGSERIAL     PRIMARY KEY,
    receipt_id   BIGINT        NOT NULL REFERENCES public.receipts(id)  ON DELETE CASCADE,
    product_id   BIGINT        NOT NULL REFERENCES public.products(id)  ON DELETE RESTRICT,
    quantity     NUMERIC(14,3) NOT NULL CHECK (quantity > 0),
    price        NUMERIC(14,2) NOT NULL CHECK (price >= 0),
    line_total   NUMERIC(16,2) GENERATED ALWAYS AS (quantity * price) STORED,
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_receipt_items_receipt_product UNIQUE (receipt_id, product_id)
);

CREATE INDEX ix_receipt_items_receipt_id ON public.receipt_items(receipt_id);
CREATE INDEX ix_receipt_items_product_id ON public.receipt_items(product_id);
CREATE INDEX ix_receipt_items_modified_at ON public.receipt_items(modified_at);

CREATE TRIGGER trg_receipt_items_modified_at
BEFORE UPDATE ON public.receipt_items
FOR EACH ROW EXECUTE FUNCTION public.trg_set_modified_at();


-- ============================================================
-- shipments — документы отгрузки (шапка)
-- ============================================================
CREATE TABLE public.shipments (
    id               BIGSERIAL     PRIMARY KEY,
    document_number  VARCHAR(64)   NOT NULL,
    warehouse_id     BIGINT        NOT NULL REFERENCES public.warehouses(id) ON DELETE RESTRICT,
    customer_name    VARCHAR(300)  NOT NULL,
    shipment_date    DATE          NOT NULL,
    status           VARCHAR(16)   NOT NULL DEFAULT 'confirmed',
    comment          TEXT,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_shipments_document_number UNIQUE (document_number),
    CONSTRAINT chk_shipments_status CHECK (status IN ('draft','confirmed','cancelled'))
);

CREATE INDEX ix_shipments_warehouse_id  ON public.shipments(warehouse_id);
CREATE INDEX ix_shipments_shipment_date ON public.shipments(shipment_date);
CREATE INDEX ix_shipments_modified_at   ON public.shipments(modified_at);

CREATE TRIGGER trg_shipments_modified_at
BEFORE UPDATE ON public.shipments
FOR EACH ROW EXECUTE FUNCTION public.trg_set_modified_at();


-- ============================================================
-- shipment_items — строки отгрузки
-- ============================================================
CREATE TABLE public.shipment_items (
    id           BIGSERIAL     PRIMARY KEY,
    shipment_id  BIGINT        NOT NULL REFERENCES public.shipments(id) ON DELETE CASCADE,
    product_id   BIGINT        NOT NULL REFERENCES public.products(id)  ON DELETE RESTRICT,
    quantity     NUMERIC(14,3) NOT NULL CHECK (quantity > 0),
    price        NUMERIC(14,2) NOT NULL CHECK (price >= 0),
    line_total   NUMERIC(16,2) GENERATED ALWAYS AS (quantity * price) STORED,
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_shipment_items_shipment_product UNIQUE (shipment_id, product_id)
);

CREATE INDEX ix_shipment_items_shipment_id ON public.shipment_items(shipment_id);
CREATE INDEX ix_shipment_items_product_id  ON public.shipment_items(product_id);
CREATE INDEX ix_shipment_items_modified_at ON public.shipment_items(modified_at);

CREATE TRIGGER trg_shipment_items_modified_at
BEFORE UPDATE ON public.shipment_items
FOR EACH ROW EXECUTE FUNCTION public.trg_set_modified_at();


-- ============================================================
-- stock_movements — журнал движений товаров (append-only ledger)
-- ============================================================
CREATE TABLE public.stock_movements (
    id                    BIGSERIAL     PRIMARY KEY,
    movement_type         VARCHAR(20)   NOT NULL,
    product_id            BIGINT        NOT NULL REFERENCES public.products(id)   ON DELETE RESTRICT,
    warehouse_id          BIGINT        NOT NULL REFERENCES public.warehouses(id) ON DELETE RESTRICT,
    quantity              NUMERIC(14,3) NOT NULL CHECK (quantity <> 0),
    movement_date         TIMESTAMPTZ   NOT NULL,
    source_document_type  VARCHAR(20)   NOT NULL,
    source_document_id    BIGINT        NOT NULL,
    transfer_pair_id      BIGINT        REFERENCES public.stock_movements(id) ON DELETE RESTRICT,
    comment               TEXT,
    created_at            TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at           TIMESTAMPTZ   NOT NULL DEFAULT now(),

    -- Допустимые типы
    CONSTRAINT chk_sm_type CHECK (movement_type IN
        ('RECEIPT','SHIPMENT','TRANSFER_IN','TRANSFER_OUT','ADJUSTMENT_PLUS','ADJUSTMENT_MINUS')),

    -- Тип определяет знак количества
    CONSTRAINT chk_sm_quantity_sign CHECK (
        (movement_type IN ('RECEIPT','TRANSFER_IN','ADJUSTMENT_PLUS')   AND quantity > 0) OR
        (movement_type IN ('SHIPMENT','TRANSFER_OUT','ADJUSTMENT_MINUS') AND quantity < 0)
    ),

    -- Тип документа должен быть известен
    CONSTRAINT chk_sm_source_doc_type CHECK (source_document_type IN
        ('receipt','shipment','transfer','adjustment')),

    -- Трансферы обязаны быть в парах
    CONSTRAINT chk_sm_transfer_pair CHECK (
        (movement_type IN ('TRANSFER_IN','TRANSFER_OUT') AND transfer_pair_id IS NOT NULL) OR
        (movement_type NOT IN ('TRANSFER_IN','TRANSFER_OUT') AND transfer_pair_id IS NULL)
    )
);

CREATE INDEX ix_sm_product_date    ON public.stock_movements(product_id, movement_date);
CREATE INDEX ix_sm_warehouse_date  ON public.stock_movements(warehouse_id, movement_date);
CREATE INDEX ix_sm_movement_date   ON public.stock_movements(movement_date);
CREATE INDEX ix_sm_modified_at     ON public.stock_movements(modified_at);
CREATE INDEX ix_sm_source_doc      ON public.stock_movements(source_document_type, source_document_id);
CREATE INDEX ix_sm_transfer_pair   ON public.stock_movements(transfer_pair_id) WHERE transfer_pair_id IS NOT NULL;



-- ============================================================
-- stock_movements — append-only: запрет UPDATE/DELETE на уровне БД
-- ============================================================
CREATE OR REPLACE FUNCTION public.trg_sm_immutable()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'stock_movements is append-only: % is not allowed. Use компенсирующее движение (ADJUSTMENT).', TG_OP;
END;
$$;

CREATE TRIGGER trg_sm_no_update
BEFORE UPDATE ON public.stock_movements
FOR EACH ROW EXECUTE FUNCTION public.trg_sm_immutable();

CREATE TRIGGER trg_sm_no_delete
BEFORE DELETE ON public.stock_movements
FOR EACH ROW EXECUTE FUNCTION public.trg_sm_immutable();



-- ============================================================
-- stock_balances — текущие остатки (быстрый доступ)
-- Обновляется триггером на INSERT в stock_movements.
-- ============================================================
CREATE TABLE public.stock_balances (
    warehouse_id     BIGINT        NOT NULL REFERENCES public.warehouses(id) ON DELETE RESTRICT,
    product_id       BIGINT        NOT NULL REFERENCES public.products(id)   ON DELETE RESTRICT,
    quantity         NUMERIC(14,3) NOT NULL DEFAULT 0,
    last_movement_id BIGINT,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    modified_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),

    PRIMARY KEY (warehouse_id, product_id)
);

CREATE INDEX ix_stock_balances_product_id  ON public.stock_balances(product_id);
CREATE INDEX ix_stock_balances_modified_at ON public.stock_balances(modified_at);
CREATE INDEX ix_stock_balances_low         ON public.stock_balances(warehouse_id, product_id)
    WHERE quantity < 0;   -- частичный индекс для поиска «отрицательных остатков»

-- Триггер: поддержка остатка в актуальном состоянии при вставке движения
CREATE OR REPLACE FUNCTION public.trg_update_stock_balance()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO public.stock_balances AS sb (warehouse_id, product_id, quantity, last_movement_id)
    VALUES (NEW.warehouse_id, NEW.product_id, NEW.quantity, NEW.id)
    ON CONFLICT (warehouse_id, product_id)
    DO UPDATE SET
        quantity         = sb.quantity + EXCLUDED.quantity,
        last_movement_id = EXCLUDED.last_movement_id,
        modified_at      = now();

    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_sm_update_balance
AFTER INSERT ON public.stock_movements
FOR EACH ROW EXECUTE FUNCTION public.trg_update_stock_balance();

-- modified_at для stock_balances обновляется внутри функции через now(),
-- поэтому отдельный BEFORE UPDATE триггер не нужен.



-- ============================================================
-- etl.watermarks — high-water mark для инкрементальной загрузки
-- ============================================================
CREATE TABLE etl.watermarks (
    table_name        text PRIMARY KEY,
    last_modified_at  timestamptz,
    last_source_id    bigint,
    updated_at        timestamptz NOT NULL DEFAULT now()
);

-- ============================================================
-- etl.load_log — журнал запусков ETL
-- ============================================================
CREATE TABLE etl.load_log (
    batch_id       UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    started_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ,
    status         VARCHAR(20)  NOT NULL DEFAULT 'running',
    mode           VARCHAR(20)  NOT NULL,           -- 'initial' | 'incremental'
    rows_read      BIGINT       NOT NULL DEFAULT 0,
    rows_loaded    BIGINT       NOT NULL DEFAULT 0,
    rows_rejected  BIGINT       NOT NULL DEFAULT 0,
    error_message  TEXT,

    CONSTRAINT chk_load_log_status CHECK (status IN ('running','success','failed','partial')),
    CONSTRAINT chk_load_log_mode   CHECK (mode   IN ('initial','incremental'))
);

CREATE INDEX ix_load_log_started_at ON etl.load_log(started_at);

-- ============================================================
-- etl.quarantine — «карантин»: отвергнутые ETL-записи
-- ============================================================
CREATE TABLE etl.quarantine (
    id             BIGSERIAL   PRIMARY KEY,
    batch_id       UUID        NOT NULL REFERENCES etl.load_log(batch_id) ON DELETE CASCADE,
    source_table   VARCHAR(100) NOT NULL,
    source_id      TEXT,
    raw_data       JSONB        NOT NULL,
    reject_reason  TEXT         NOT NULL,
    rejected_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX ix_quarantine_batch_id      ON etl.quarantine(batch_id);
CREATE INDEX ix_quarantine_source_table  ON etl.quarantine(source_table);
CREATE INDEX ix_quarantine_rejected_at   ON etl.quarantine(rejected_at);


-- ============================================================
-- v_stock_balances_full — остатки с человекочитаемыми названиями
-- ============================================================
CREATE VIEW public.v_stock_balances_full AS
SELECT
    sb.warehouse_id,
    w.code        AS warehouse_code,
    w.name        AS warehouse_name,
    sb.product_id,
    p.sku,
    p.name        AS product_name,
    c.name        AS category_name,
    p.unit,
    sb.quantity,
    p.min_stock,
    (sb.quantity < p.min_stock)        AS is_below_min,
    (sb.quantity < 0)                  AS is_negative,
    sb.modified_at
FROM public.stock_balances sb
JOIN public.warehouses w ON w.id = sb.warehouse_id
JOIN public.products  p  ON p.id = sb.product_id
JOIN public.categories c ON c.id = p.category_id;

-- ============================================================
-- v_stock_balances_check — сверка: остаток из ledger vs stock_balances
-- ============================================================
CREATE VIEW public.v_stock_balances_check AS
WITH from_ledger AS (
    SELECT warehouse_id, product_id, SUM(quantity) AS qty
    FROM public.stock_movements
    GROUP BY warehouse_id, product_id
)
SELECT
    COALESCE(b.warehouse_id, l.warehouse_id) AS warehouse_id,
    COALESCE(b.product_id,   l.product_id)   AS product_id,
    COALESCE(b.quantity, 0)                  AS qty_in_balance_table,
    COALESCE(l.qty,      0)                  AS qty_from_ledger,
    COALESCE(b.quantity, 0) - COALESCE(l.qty, 0) AS diff
FROM public.stock_balances b
FULL OUTER JOIN from_ledger l
     ON l.warehouse_id = b.warehouse_id
    AND l.product_id   = b.product_id
WHERE COALESCE(b.quantity, 0) <> COALESCE(l.qty, 0);
