"""CLI: python -m warehouse_gen.etl <bootstrap|show|contract|stg-run|logs|quarantine|test-quarantine|dwh-run|dwh-status> --dsn ..."""
import argparse
from ..db import Database
from .contract import all_table_names, get_contract
from .watermark import bootstrap_watermarks, get_all_watermarks
from .staging import (
    add_to_quarantine,
    bootstrap_staging,
    run_staging_load,
    start_batch,
    finish_batch,
)
from .dwh import get_ch_client, run_dwh_load


from .marts import refresh_all_marts


def cmd_marts_run(args):
    db = Database(args.dsn)
    try:
        ch = get_ch_client(
            host=args.ch_host,
            port=args.ch_port,
            username=args.ch_user,
            password=args.ch_password,
            database=args.ch_db,
        )
        res = refresh_all_marts(ch)
        print(f"[marts] refreshed: {res}")
    finally:
        db.close()

def cmd_bootstrap(args):
    db = Database(args.dsn)
    try:
        bootstrap_watermarks(db)
        bootstrap_staging(db)
        db.commit()
        print("[etl] watermarks + staging bootstrapped")
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def cmd_show(args):
    db = Database(args.dsn)
    try:
        wm = get_all_watermarks(db)
        print(f"{'table':20s} {'modified_at':30s} {'source_id':12s} initial")
        print("-" * 80)
        for name in all_table_names():
            w = wm.get(name, {})
            print(f"{name:20s} {str(w.get('last_modified_at')):30s} "
                  f"{str(w.get('last_source_id')):12s} {w.get('is_initial')}")
    finally:
        db.close()


def cmd_contract(args):
    print(f"{'table':20s} {'wm_col':12s} {'wm_type':10s} {'freq':6s} {'ord':4s} dim")
    print("-" * 70)
    for name in all_table_names():
        c = get_contract(name)
        print(f"{c.table:20s} {c.wm_column:12s} {c.wm_type:10s} "
              f"{c.extract_freq:6s} {c.load_order:<4d} {c.is_dimension}")


def cmd_stg_run(args):
    db = Database(args.dsn)
    try:
        batch_id = run_staging_load(
            db,
            args.mode,
            advance_wm=not args.no_advance,
            limit_per_table=args.limit,
        )
        print(f"[etl] staging load OK, batch_id={batch_id}")
    finally:
        db.close()


def cmd_logs(args):
    db = Database(args.dsn)
    try:
        rows = db.fetch(
            """
            SELECT batch_id, started_at, finished_at, status, mode,
                   rows_read, rows_loaded, rows_rejected, error_message
              FROM etl.load_log
             ORDER BY started_at DESC
             LIMIT %s
            """,
            (args.limit,),
        )
        print(f"{'batch_id':36s} {'started_at':20s} {'status':8s} {'mode':11s} "
              f"{'read':>8s} {'loaded':>8s} {'rej':>5s}")
        print("-" * 110)
        for r in rows:
            bid, st, fin, status, mode, rr, rl, rj, err = r
            print(f"{str(bid):36s} {st.strftime('%Y-%m-%d %H:%M:%S'):20s} "
                  f"{status:8s} {mode:11s} {rr:8d} {rl:8d} {rj:5d}")
            if err:
                print(f"  error: {err}")
    finally:
        db.close()


def cmd_quarantine(args):
    db = Database(args.dsn)
    try:
        rows = db.fetch(
            """
            SELECT id, batch_id, source_table, source_id, reject_reason, rejected_at
              FROM etl.quarantine
             ORDER BY rejected_at DESC
             LIMIT %s
            """,
            (args.limit,),
        )
        print(f"{'id':>6s} {'source_table':20s} {'source_id':10s} "
              f"{'reason':30s} {'rejected_at':20s}")
        print("-" * 100)
        for r in rows:
            qid, bid, tbl, sid, reason, rat = r
            print(f"{qid:6d} {tbl:20s} {str(sid):10s} "
                  f"{reason[:30]:30s} {rat.strftime('%Y-%m-%d %H:%M:%S'):20s}")
    finally:
        db.close()


def cmd_test_quarantine(args):
    db = Database(args.dsn)
    try:
        batch_id = start_batch(db, "incremental")
        add_to_quarantine(
            db,
            batch_id=batch_id,
            source_table="stock_movements",
            source_id=999999999,
            raw_data={"id": 999999999, "quantity": -10, "movement_type": "RECEIPT"},
            reject_reason="TEST: quantity < 0 for RECEIPT (chk_sm_quantity_sign)",
        )
        finish_batch(db, batch_id, "partial", rows_read=1, rows_loaded=0, rows_rejected=1)
        db.commit()
        print(f"[etl] test quarantine row inserted, batch_id={batch_id}")
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def cmd_dwh_run(args):
    db = Database(args.dsn)
    try:
        ch = get_ch_client(
            host=args.ch_host,
            port=args.ch_port,
            username=args.ch_user,
            password=args.ch_password,
            database=args.ch_db,
        )
        res = run_dwh_load(
            db,
            ch,
            mode=args.mode,
            staging_batch_ids=args.staging_batch_id,
        )
        print(f"[dwh] result={res}")
    finally:
        db.close()


def cmd_dwh_status(args):
    db = Database(args.dsn)
    try:
        rows = db.fetch(
            """
            SELECT l.staging_batch_id, l.dwh_batch_id, l.loaded_at,
                   ll.status, ll.mode, ll.rows_read, ll.rows_loaded, ll.rows_rejected
              FROM etl.dwh_loaded_staging_batches l
              JOIN etl.load_log ll ON ll.batch_id = l.dwh_batch_id
             ORDER BY l.loaded_at DESC
             LIMIT %s
            """,
            (args.limit,),
        )
        print(f"{'staging_batch_id':36s} {'dwh_batch_id':36s} {'status':8s} "
              f"{'mode':11s} {'read':>8s} {'loaded':>8s} {'rej':>5s}")
        print("-" * 130)
        for r in rows:
            sb, dbid, lat, status, mode, rr, rl, rj = r
            print(f"{str(sb):36s} {str(dbid):36s} {status:8s} "
                  f"{mode:11s} {rr:8d} {rl:8d} {rj:5d}")
    finally:
        db.close()


def main(argv=None):
    p = argparse.ArgumentParser(prog="warehouse_gen.etl")
    p.add_argument("--dsn", required=True,
                   help="postgresql://user:pass@host:5432/postgres")
    p.add_argument("--ch-host", default="localhost")
    p.add_argument("--ch-port", type=int, default=8123)
    p.add_argument("--ch-user", default="default")
    p.add_argument("--ch-password", default="")
    p.add_argument("--ch-db", default="dwh")

    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("bootstrap").set_defaults(func=cmd_bootstrap)
    sub.add_parser("show").set_defaults(func=cmd_show)
    sub.add_parser("contract").set_defaults(func=cmd_contract)

    p_run = sub.add_parser("stg-run")
    p_run.add_argument("--mode", choices=("initial", "incremental"), required=True)
    p_run.add_argument("--no-advance", action="store_true")
    p_run.add_argument("--limit", type=int, default=None)
    p_run.set_defaults(func=cmd_stg_run)

    p_logs = sub.add_parser("logs")
    p_logs.add_argument("--limit", type=int, default=20)
    p_logs.set_defaults(func=cmd_logs)

    p_q = sub.add_parser("quarantine")
    p_q.add_argument("--limit", type=int, default=50)
    p_q.set_defaults(func=cmd_quarantine)

    sub.add_parser("test-quarantine").set_defaults(func=cmd_test_quarantine)

    p_dwh = sub.add_parser("dwh-run")
    p_dwh.add_argument("--mode", choices=("initial", "incremental"), required=True)
    p_dwh.add_argument(
        "--staging-batch-id", action="append", default=None,
        help="UUID staging-батча (можно несколько раз); по умолчанию все необработанные",
    )
    p_dwh.set_defaults(func=cmd_dwh_run)

    p_dwh_st = sub.add_parser("dwh-status")
    p_dwh_st.add_argument("--limit", type=int, default=20)
    p_dwh_st.set_defaults(func=cmd_dwh_status)

    sub.add_parser("marts-run").set_defaults(func=cmd_marts_run)

    args = p.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()