"""CLI: python -m warehouse_gen {init|incremental|verify} --dsn ..."""
import argparse
import sys
import time

from .config import Config
from .db import Database
from .generator import Generator


def cmd_init(args):
    cfg = Config(seed=args.seed, target_movements=args.movements,
                 years=args.years, n_products=args.products)
    db = Database(args.dsn)
    try:
        t0 = time.time()
        gen = Generator(db, cfg)
        gen.generate_dictionaries()
        gen.generate_initial()
        print(f"[init] elapsed {time.time() - t0:.1f}s")
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def cmd_incremental(args):
    cfg = Config(seed=args.seed)
    db = Database(args.dsn)
    try:
        gen = Generator(db, cfg)
        gen.generate_incremental(days=args.days, new_products=args.new_products,
                                 new_suppliers=args.new_suppliers,
                                 update_pct=args.update_pct)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def cmd_verify(args):
    db = Database(args.dsn)
    checks = [
        ("movements count",
         "SELECT COUNT(*) FROM stock_movements"),
        ("by type",
         "SELECT movement_type, COUNT(*) FROM stock_movements "
         "GROUP BY movement_type ORDER BY 1"),
        ("balance diff (must be empty)",
         "SELECT * FROM v_stock_balances_check LIMIT 5"),
        ("orphan transfers (must be empty)",
         "SELECT id FROM stock_movements WHERE movement_type IN ('TRANSFER_IN','TRANSFER_OUT') "
         "AND transfer_pair_id IS NULL LIMIT 5"),
        ("duplicates in receipt_items (must be empty)",
         "SELECT receipt_id, product_id, COUNT(*) FROM receipt_items "
         "GROUP BY 1,2 HAVING COUNT(*) > 1 LIMIT 5"),
    ]
    for title, sql in checks:
        rows = db.fetch(sql)
        print(f"\n--- {title} ---")
        if not rows:
            print("  (empty — OK)")
        else:
            for r in rows[:10]:
                print("  ", r)
    db.close()


def main(argv=None):
    p = argparse.ArgumentParser(prog="warehouse_gen")
    p.add_argument("--dsn", required=True,
                   help="например: postgresql://user:pass@localhost:5432/warehouse")
    sub = p.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Первичная генерация справочников + истории")
    p_init.add_argument("--seed", type=int, default=42)
    p_init.add_argument("--movements", type=int, default=1_000_000)
    p_init.add_argument("--years", type=int, default=2)
    p_init.add_argument("--products", type=int, default=800)
    p_init.set_defaults(func=cmd_init)

    p_inc = sub.add_parser("incremental", help="Инкрементальная генерация")
    p_inc.add_argument("--seed", type=int, default=43)
    p_inc.add_argument("--days", type=int, default=1)
    p_inc.add_argument("--new-products", type=int, default=5)
    p_inc.add_argument("--new-suppliers", type=int, default=2)
    p_inc.add_argument("--update-pct", type=float, default=1.0)
    p_inc.set_defaults(func=cmd_incremental)

    p_ver = sub.add_parser("verify", help="Sanity-check после генерации")
    p_ver.set_defaults(func=cmd_verify)

    args = p.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()