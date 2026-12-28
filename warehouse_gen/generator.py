"""Основная логика генерации данных «Склад»."""
import math
import random
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from decimal import Decimal

from .config import (
    Config, CATEGORIES, PRODUCT_TEMPLATES, BRANDS, UNITS_BY_CATEGORY,
    SUPPLIER_PREFIXES, SUPPLIER_NAMES, WAREHOUSES, CUSTOMERS,
)
from .db import Database, BatchBuffer, IdAllocator


# ---------------------------------------------------------------
# In-memory остатки: {(warehouse_id, product_id): qty}
# ---------------------------------------------------------------
class WarehouseState:
    def __init__(self):
        self._stock: dict[tuple[int, int], Decimal] = {}

    def get(self, wh: int, prod: int) -> Decimal:
        return self._stock.get((wh, prod), Decimal("0"))

    def add(self, wh: int, prod: int, delta: Decimal):
        key = (wh, prod)
        self._stock[key] = self._stock.get(key, Decimal("0")) + delta

    def products_in_stock(self, wh: int) -> list[tuple[int, Decimal]]:
        return [
            (p, q) for (w, p), q in self._stock.items()
            if w == wh and q > 0
        ]


# ---------------------------------------------------------------
# Генератор
# ---------------------------------------------------------------
class Generator:
    def __init__(self, db: Database, cfg: Config):
        self.db = db
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        self.state = WarehouseState()
        self.ids = IdAllocator(db)

        # справочники в памяти после генерации
        self.categories: list[dict] = []
        self.products: list[dict] = []
        self.suppliers: list[dict] = []
        self.warehouses: list[dict] = []

        # счётчики номеров документов по годам
        self._receipt_seq: dict[int, int] = defaultdict(int)
        self._shipment_seq: dict[int, int] = defaultdict(int)

        # батч-буферы
        self.buf_receipts      = BatchBuffer(db, "receipts",       self._cols_receipts(),      cfg.batch_threshold)
        self.buf_receipt_items = BatchBuffer(db, "receipt_items",  self._cols_receipt_items(), cfg.batch_threshold)
        self.buf_shipments     = BatchBuffer(db, "shipments",      self._cols_shipments(),     cfg.batch_threshold)
        self.buf_ship_items    = BatchBuffer(db, "shipment_items", self._cols_shipment_items(),cfg.batch_threshold)
        self.buf_movements     = BatchBuffer(db, "stock_movements",self._cols_movements(),     cfg.batch_threshold)

    # ---------------- columns ----------------
    @staticmethod
    def _cols_categories():
        return ["id", "name", "parent_id", "created_at", "modified_at"]
    @staticmethod
    def _cols_products():
        return ["id", "sku", "name", "category_id", "unit", "purchase_price",
                "min_stock", "is_active", "created_at", "modified_at"]
    @staticmethod
    def _cols_suppliers():
        return ["id", "name", "inn", "contact_email", "contact_phone",
                "address", "is_active", "created_at", "modified_at"]
    @staticmethod
    def _cols_warehouses():
        return ["id", "code", "name", "address", "is_active", "created_at", "modified_at"]
    @staticmethod
    def _cols_receipts():
        return ["id", "document_number", "supplier_id", "warehouse_id",
                "receipt_date", "status", "created_at", "modified_at"]
    @staticmethod
    def _cols_receipt_items():
        return ["id", "receipt_id", "product_id", "quantity", "price",
                "created_at", "modified_at"]
    @staticmethod
    def _cols_shipments():
        return ["id", "document_number", "warehouse_id", "customer_name",
                "shipment_date", "status", "created_at", "modified_at"]
    @staticmethod
    def _cols_shipment_items():
        return ["id", "shipment_id", "product_id", "quantity", "price",
                "created_at", "modified_at"]
    @staticmethod
    def _cols_movements():
        return ["id", "movement_type", "product_id", "warehouse_id", "quantity",
                "movement_date", "source_document_type", "source_document_id",
                "transfer_pair_id", "created_at", "modified_at"]

    # ============================================================
    # 1. Справочники
    # ============================================================
    def generate_dictionaries(self):
        now = datetime.utcnow()
        self._generate_categories(now)
        self._generate_warehouses(now)
        self._generate_suppliers(now)
        self._generate_products(now)
        self.db.commit()
        print(f"[dict] categories={len(self.categories)} "
              f"warehouses={len(self.warehouses)} "
              f"suppliers={len(self.suppliers)} "
              f"products={len(self.products)}")

    def _generate_categories(self, now: datetime):
        ids = self.ids.allocate("categories", len(CATEGORIES))
        rows = [(cid, name, None, now, now) for cid, name in zip(ids, CATEGORIES)]
        self.db.copy_rows("categories", self._cols_categories(), rows)
        self.categories = [{"id": i, "name": n} for i, n in zip(ids, CATEGORIES)]

    def _generate_warehouses(self, now: datetime):
        rows = []
        ids = self.ids.allocate("warehouses", len(WAREHOUSES))
        for wid, (code, name, addr) in zip(ids, WAREHOUSES):
            rows.append((wid, code, name, addr, True, now, now))
        self.db.copy_rows("warehouses", self._cols_warehouses(), rows)
        self.warehouses = [{"id": i, "code": c, "name": n}
                           for i, (c, n, _) in zip(ids, WAREHOUSES)]

    def _generate_suppliers(self, now: datetime):
        ids = self.ids.allocate("suppliers", self.cfg.n_suppliers)
        rows = []
        used_names = set()
        self.suppliers = []
        for sid in ids:
            # уникальное имя
            for _ in range(100):
                prefix = self.rng.choice(SUPPLIER_PREFIXES)
                name = f'{prefix} "{self.rng.choice(SUPPLIER_NAMES)}"'
                if name not in used_names:
                    used_names.add(name)
                    break
            inn = "".join(self.rng.choices("0123456789", k=10))
            email = f"info{self.rng.randint(1, 999)}@supplier.ru"
            phone = f"+7 ({self.rng.randint(900, 999)}) " \
                    f"{self.rng.randint(100, 999)}-{self.rng.randint(10, 99)}-{self.rng.randint(10, 99)}"
            addr = f"г. Город{self.rng.randint(1, 100)}, ул. Поставщиков, {self.rng.randint(1, 200)}"
            rows.append((sid, name, inn, email, phone, addr, True, now, now))
            self.suppliers.append({"id": sid, "name": name})
        self.db.copy_rows("suppliers", self._cols_suppliers(), rows)

    def _generate_products(self, now: datetime):
        ids = self.ids.allocate("products", self.cfg.n_products)
        rows = []
        self.products = []
        for i, pid in enumerate(ids, start=1):
            cat = self.rng.choice(self.categories)
            word = self.rng.choice(PRODUCT_TEMPLATES[cat["name"]])
            brand = self.rng.choice(BRANDS)
            variant = f"{self.rng.randint(100, 2000)}" \
                      f"{self.rng.choice(['мл', 'г', 'шт', 'л', 'кг'])}"
            name = f"{brand} {word} {variant}"
            unit = self.rng.choice(UNITS_BY_CATEGORY[cat["name"]])
            price = round(self.rng.uniform(self.cfg.product_price_min,
                                           self.cfg.product_price_max), 2)
            min_stock = round(price * 0.05, 3) if unit != "шт" else self.rng.randint(10, 100)
            sku = f'SKU-{cat["id"]:02d}-{i:05d}'
            rows.append((pid, sku, name, cat["id"], unit, price,
                         min_stock, True, now, now))
            self.products.append({
                "id": pid, "sku": sku, "name": name,
                "category_id": cat["id"], "unit": unit,
                "purchase_price": price,
            })
        self.db.copy_rows("products", self._cols_products(), rows)

    # ============================================================
    # 2. Первичная генерация
    # ============================================================
    def generate_initial(self):
        start_date = date.today() - timedelta(days=self.cfg.years * 365)
        end_date   = date.today() - timedelta(days=1)

        total_days = (end_date - start_date).days + 1
        target_per_day = self.cfg.target_movements / total_days

        generated = 0
        cur = start_date
        day_idx = 0
        while cur <= end_date:
            # с шумом ±30%
            day_target = max(1, int(target_per_day * self.rng.uniform(0.7, 1.3)))
            generated += self._generate_day(cur, day_target)

            # flush и commit раз в неделю
            if day_idx % 7 == 6:
                self._flush_all()
                self.db.commit()

            if day_idx % 30 == 0:
                print(f"[gen] {cur}  movements={generated:,}/{self.cfg.target_movements:,}")

            cur += timedelta(days=1)
            day_idx += 1

        self._flush_all()
        self.db.commit()
        print(f"[gen] done. total movements = {generated:,}")

    def _generate_day(self, day: date, target: int) -> int:
        """Генерирует один день, возвращает число движений."""
        n_receipt_mv  = int(target * self.cfg.p_receipt)
        n_ship_mv     = int(target * self.cfg.p_shipment)
        n_transfer_mv = int(target * self.cfg.p_transfer)     # чётное (пары)
        n_adjust_mv   = target - n_receipt_mv - n_ship_mv - n_transfer_mv
        n_transfer_pairs = max(0, n_transfer_mv // 2)

        actual = 0
        actual += self._gen_receipts(day, n_receipt_mv)
        actual += self._gen_shipments(day, n_ship_mv)
        actual += self._gen_transfers(day, n_transfer_pairs)
        actual += self._gen_adjustments(day, n_adjust_mv)
        return actual

    # ------- receipts -------
    def _gen_receipts(self, day: date, n_mv: int) -> int:
        if n_mv <= 0:
            return 0
        items_avg = (self.cfg.receipt_items_min + self.cfg.receipt_items_max) / 2
        n_docs = max(1, int(n_mv / items_avg))
        count = 0
        now = datetime.utcnow()
        receipt_ids = self.ids.allocate("receipts", n_docs)
        item_ids = self.ids.allocate("receipt_items", n_mv)  # с запасом
        mov_ids = self.ids.allocate("stock_movements", n_mv)
        item_pos = mov_pos = 0

        for rid in receipt_ids:
            supplier = self.rng.choice(self.suppliers)
            warehouse = self.rng.choice(self.warehouses)
            n_items = self.rng.randint(self.cfg.receipt_items_min,
                                       self.cfg.receipt_items_max)
            if item_pos + n_items > len(item_ids):
                n_items = len(item_ids) - item_pos
            if n_items <= 0 or mov_pos + n_items > len(mov_ids):
                break

            doc_time = self._random_work_datetime(day)
            doc_number = self._next_doc_number("receipt", day.year)
            self.buf_receipts.add(
                rid, doc_number, supplier["id"], warehouse["id"],
                day, "confirmed", now, now,
            )

            # уникальные товары внутри документа
            prods = self.rng.sample(self.products, n_items)
            for p in prods:
                qty = round(self.rng.uniform(1, 100), 3)
                qty_dec = Decimal(str(qty))
                price = round(p["purchase_price"]
                              * (1 + self.rng.uniform(-self.cfg.receipt_price_jitter,
                                                       self.cfg.receipt_price_jitter)), 2)
                self.buf_receipt_items.add(
                    item_ids[item_pos], rid, p["id"], qty_dec, price, now, now,
                )
                self.buf_movements.add(
                    mov_ids[mov_pos], "RECEIPT", p["id"], warehouse["id"],
                    qty_dec, doc_time, "receipt", rid, None, now, now,
                )
                self.state.add(warehouse["id"], p["id"], qty_dec)
                item_pos += 1
                mov_pos += 1
                count += 1
        return count

    # ------- shipments -------
    def _gen_shipments(self, day: date, n_mv: int) -> int:
        if n_mv <= 0:
            return 0
        items_avg = (self.cfg.shipment_items_min + self.cfg.shipment_items_max) / 2
        n_docs = max(1, int(n_mv / items_avg))
        count = 0
        now = datetime.utcnow()
        shipment_ids = self.ids.allocate("shipments", n_docs)
        item_ids = self.ids.allocate("shipment_items", n_mv)
        mov_ids = self.ids.allocate("stock_movements", n_mv)
        item_pos = mov_pos = 0

        for sid in shipment_ids:
            warehouse = self.rng.choice(self.warehouses)
            avail = self.state.products_in_stock(warehouse["id"])
            if not avail:
                continue
            n_items = min(
                self.rng.randint(self.cfg.shipment_items_min,
                                 self.cfg.shipment_items_max),
                len(avail),
            )
            if item_pos + n_items > len(item_ids) or mov_pos + n_items > len(mov_ids):
                break

            doc_time = self._random_work_datetime(day)
            doc_number = self._next_doc_number("shipment", day.year)
            self.buf_shipments.add(
                sid, doc_number, warehouse["id"],
                self.rng.choice(CUSTOMERS), day, "confirmed", now, now,
            )

            chosen = self.rng.sample(avail, n_items)
            for prod_id, on_hand in chosen:
                # не больше 50% текущего остатка
                max_qty = float(on_hand) * 0.5
                if max_qty < 1:
                    max_qty = float(on_hand)
                qty = round(self.rng.uniform(min(1, max_qty), max_qty), 3)
                if qty <= 0:
                    continue
                qty_dec = Decimal(str(qty))
                prod = next(p for p in self.products if p["id"] == prod_id)
                price = round(prod["purchase_price"]
                              * self.rng.uniform(self.cfg.shipment_markup_min,
                                                 self.cfg.shipment_markup_max), 2)
                self.buf_ship_items.add(
                    item_ids[item_pos], sid, prod_id, qty_dec, price, now, now,
                )
                self.buf_movements.add(
                    mov_ids[mov_pos], "SHIPMENT", prod_id, warehouse["id"],
                    -qty_dec, doc_time, "shipment", sid, None, now, now,
                )
                self.state.add(warehouse["id"], prod_id, -qty_dec)
                item_pos += 1
                mov_pos += 1
                count += 1
        return count

    # ------- transfers (пара движений) -------
    def _gen_transfers(self, day: date, n_pairs: int) -> int:
        if n_pairs <= 0 or len(self.warehouses) < 2:
            return 0
        count = 0
        now = datetime.utcnow()
        mov_ids = self.ids.allocate("stock_movements", n_pairs * 2)

        for i in range(n_pairs):
            src, dst = self.rng.sample(self.warehouses, 2)
            avail = self.state.products_in_stock(src["id"])
            if not avail:
                continue
            prod_id, on_hand = self.rng.choice(avail)
            max_qty = float(on_hand) * 0.3
            if max_qty < 0.5:
                continue
            qty = round(self.rng.uniform(0.5, max_qty), 3)
            if qty <= 0:
                continue
            qty_dec = Decimal(str(qty))
            doc_time = self._random_work_datetime(day)
            # один источник, один документ - общий для пары
            # здесь source_document_type='transfer', source_document_id = out_id (условно)
            out_id = mov_ids[i * 2]
            in_id  = mov_ids[i * 2 + 1]
            self.buf_movements.add(
                out_id, "TRANSFER_OUT", prod_id, src["id"],
                -qty_dec, doc_time, "transfer", out_id, in_id, now, now,
            )
            self.buf_movements.add(
                in_id, "TRANSFER_IN", prod_id, dst["id"],
                +qty_dec, doc_time, "transfer", out_id, out_id, now, now,
            )
            self.state.add(src["id"], prod_id, -qty_dec)
            self.state.add(dst["id"], prod_id, +qty_dec)
            count += 2
        return count

    # ------- adjustments -------
    def _gen_adjustments(self, day: date, n_mv: int) -> int:
        if n_mv <= 0:
            return 0
        count = 0
        now = datetime.utcnow()
        mov_ids = self.ids.allocate("stock_movements", n_mv)

        for j in range(n_mv):
            warehouse = self.rng.choice(self.warehouses)
            avail = self.state.products_in_stock(warehouse["id"])
            if not avail:
                continue
            prod_id, on_hand = self.rng.choice(avail)
            # инвентаризация: излишек или недостача
            sign = self.rng.choice([1, 1, -1])  # чуть чаще излишки
            max_delta = float(on_hand) * 0.1
            if max_delta < 0.5:
                continue
            qty = round(self.rng.uniform(0.5, max_delta), 3)
            if qty <= 0:
                continue
            qty_dec = Decimal(str(qty)) * sign
            mv_type = "ADJUSTMENT_PLUS" if sign > 0 else "ADJUSTMENT_MINUS"
            doc_time = self._random_work_datetime(day)
            self.buf_movements.add(
                mov_ids[j], mv_type, prod_id, warehouse["id"],
                qty_dec, doc_time, "adjustment", mov_ids[j], None, now, now,
            )
            self.state.add(warehouse["id"], prod_id, qty_dec)
            count += 1
        return count

    # ------- helpers -------
    def _random_work_datetime(self, day: date) -> datetime:
        h = self.rng.randint(self.cfg.work_hour_from, self.cfg.work_hour_to)
        m = self.rng.randint(0, 59)
        s = self.rng.randint(0, 59)
        return datetime.combine(day, time(h, m, s))

    def _next_doc_number(self, kind: str, year: int) -> str:
        if kind == "receipt":
            self._receipt_seq[year] += 1
            n = self._receipt_seq[year]
            return f"ПН-{year}-{n:06d}"
        else:
            self._shipment_seq[year] += 1
            n = self._shipment_seq[year]
            return f"ОТ-{year}-{n:06d}"

    def _flush_all(self):
        self.buf_receipts.flush()
        self.buf_receipt_items.flush()
        self.buf_shipments.flush()
        self.buf_ship_items.flush()
        self.buf_movements.flush()

    # ============================================================
    # 3. Инкрементальная генерация
    # ============================================================
    def generate_incremental(self, days: int = 1, new_products: int = 5,
                             new_suppliers: int = 2, update_pct: float = 1.0):
        self._load_dictionaries_from_db()

        # новые справочники
        self._add_new_products(new_products)
        self._add_new_suppliers(new_suppliers)

        # изменения существующих (для проверки SCD2)
        self._update_random_products(update_pct)
        self._update_random_suppliers(update_pct * 2)

        # новые движения за последние/следующие N дней
        last = self.db.fetch("SELECT MAX(movement_date) FROM stock_movements")[0][0]
        start = (last + timedelta(days=1)).date() if last else date.today()
        target_per_day = self.cfg.target_movements / (self.cfg.years * 365)
        generated = 0
        for i in range(days):
            d = start + timedelta(days=i)
            generated += self._generate_day(d, int(target_per_day))
        self._flush_all()
        self.db.commit()
        print(f"[incr] days={days} movements={generated}")

    def _load_dictionaries_from_db(self):
        self.categories = [
            {"id": r[0], "name": r[1]}
            for r in self.db.fetch("SELECT id, name FROM categories")
        ]
        self.warehouses = [
            {"id": r[0], "code": r[1], "name": r[2]}
            for r in self.db.fetch("SELECT id, code, name FROM warehouses")
        ]
        self.suppliers = [
            {"id": r[0], "name": r[1]}
            for r in self.db.fetch("SELECT id, name FROM suppliers WHERE is_active")
        ]
        self.products = [
            {"id": r[0], "sku": r[1], "name": r[2], "category_id": r[3],
             "unit": r[4], "purchase_price": float(r[5])}
            for r in self.db.fetch(
                "SELECT id, sku, name, category_id, unit, purchase_price "
                "FROM products WHERE is_active"
            )
        ]
        # загрузить остатки
        for wid, pid, qty in self.db.fetch(
            "SELECT warehouse_id, product_id, quantity FROM stock_balances"
        ):
            self.state.add(wid, pid, qty)

        # продолжить нумерацию документов: восстановим счётчики
        for year, n in self.db.fetch(
            "SELECT EXTRACT(YEAR FROM receipt_date)::int, MAX(document_number) "
            "FROM receipts GROUP BY 1"
        ):
            try:
                self._receipt_seq[year] = int(n.split("-")[-1])
            except (ValueError, AttributeError):
                pass
        for year, n in self.db.fetch(
            "SELECT EXTRACT(YEAR FROM shipment_date)::int, MAX(document_number) "
            "FROM shipments GROUP BY 1"
        ):
            try:
                self._shipment_seq[year] = int(n.split("-")[-1])
            except (ValueError, AttributeError):
                pass

    def _add_new_products(self, n: int):
        if n <= 0:
            return
        ids = self.ids.allocate("products", n)
        now = datetime.utcnow()
        rows = []
        for i, pid in enumerate(ids, start=1):
            cat = self.rng.choice(self.categories)
            brand = self.rng.choice(BRANDS)
            word = self.rng.choice(PRODUCT_TEMPLATES[cat["name"]])
            name = f"{brand} {word} NEW-{pid}"
            unit = self.rng.choice(UNITS_BY_CATEGORY[cat["name"]])
            price = round(self.rng.uniform(self.cfg.product_price_min,
                                           self.cfg.product_price_max), 2)
            sku = f"SKU-{cat['id']:02d}-NEW-{pid:05d}"
            rows.append((pid, sku, name, cat["id"], unit, price,
                         50, True, now, now))
        self.db.copy_rows("products", self._cols_products(), rows)
        print(f"[incr] added {n} new products")

    def _add_new_suppliers(self, n: int):
        if n <= 0:
            return
        ids = self.ids.allocate("suppliers", n)
        now = datetime.utcnow()
        rows = []
        for sid in ids:
            name = f'{self.rng.choice(SUPPLIER_PREFIXES)} "NEW-{sid}-' \
                   f'{self.rng.choice(SUPPLIER_NAMES)}"'
            inn = "".join(self.rng.choices("0123456789", k=10))
            rows.append((sid, name, inn, f"new{sid}@supplier.ru",
                         "+7 (999) 000-00-00", "—", True, now, now))
        self.db.copy_rows("suppliers", self._cols_suppliers(), rows)
        print(f"[incr] added {n} new suppliers")

    def _update_random_products(self, pct: float):
        """Обновить purchase_price у pct% товаров — сработает триггер modified_at."""
        n = max(1, int(len(self.products) * pct / 100))
        ids = [p["id"] for p in self.rng.sample(self.products, min(n, len(self.products)))]
        with self.db.conn.cursor() as cur:
            cur.execute(
                "UPDATE products "
                "SET purchase_price = ROUND((purchase_price * (1 + (random()-0.5)/10))::numeric, 2) "
                "WHERE id = ANY(%s)",
                (ids,),
            )
        print(f"[incr] updated purchase_price for {n} products")

    def _update_random_suppliers(self, pct: float):
        n = max(1, int(len(self.suppliers) * pct / 100))
        ids = [s["id"] for s in self.rng.sample(self.suppliers, min(n, len(self.suppliers)))]
        with self.db.conn.cursor() as cur:
            cur.execute(
                "UPDATE suppliers "
                "SET contact_email = 'updated_' || id || '@supplier.ru', "
                "    contact_phone = '+7 (900) ' || lpad((random()*999)::int::text, 3, '0') "
                "                                || '-' || lpad((random()*99)::int::text, 2, '0') "
                "                                || '-' || lpad((random()*99)::int::text, 2, '0') "
                "WHERE id = ANY(%s)",
                (ids,),
            )
        print(f"[incr] updated contacts for {n} suppliers")