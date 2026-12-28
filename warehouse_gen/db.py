"""Работа с PostgreSQL: соединение, bulk-insert через COPY, id-аллокатор."""
import io
from datetime import date, datetime
from decimal import Decimal

import psycopg2


class Database:
    def __init__(self, dsn: str):
        self.conn = psycopg2.connect(dsn, client_encoding='UTF8')
        self.conn.autocommit = False

    def commit(self):
        self.conn.commit()

    def rollback(self):
        self.conn.rollback()

    def close(self):
        self.conn.close()

    # ---- COPY bulk insert ----
    def copy_rows(self, table: str, columns: list[str], rows: list[tuple]):
        if not rows:
            return
        buf = io.StringIO()
        for row in rows:
            buf.write("\t".join(self._fmt(v) for v in row))
            buf.write("\n")
        buf.seek(0)
        with self.conn.cursor() as cur:
            cur.copy_from(buf, table, columns=columns, sep="\t", null="\\N")

    @staticmethod
    def _fmt(v) -> str:
        if v is None:
            return "\\N"
        if isinstance(v, bool):
            return "t" if v else "f"
        if isinstance(v, (datetime, date)):
            return v.isoformat()
        if isinstance(v, Decimal):
            return format(v, "f")
        return str(v)

    # ---- малые запросы ----
    def fetch(self, sql: str, params=None) -> list[tuple]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def execute(self, sql: str, params=None):
        with self.conn.cursor() as cur:
            cur.execute(sql, params)


class BatchBuffer:
    """Буфер строк для COPY: копит N строк, потом flush."""
    def __init__(self, db: Database, table: str, columns: list[str], threshold: int):
        self.db = db
        self.table = table
        self.columns = columns
        self.threshold = threshold
        self._rows: list[tuple] = []

    def add(self, *row):
        self._rows.append(row)
        if len(self._rows) >= self.threshold:
            self.flush()

    def flush(self):
        if self._rows:
            self.db.copy_rows(self.table, self.columns, self._rows)
            self._rows = []


class IdAllocator:
    """Выдаёт id из sequence пачкой: быстрее, чем RETURNING на каждой вставке."""
    def __init__(self, db: Database):
        self.db = db

    def allocate(self, table: str, n: int, column: str = "id") -> list[int]:
        if n <= 0:
            return []
        seq = f"{table}_{column}_seq"
        with self.db.conn.cursor() as cur:
            cur.execute(
                f"SELECT nextval('{seq}') FROM generate_series(1, %s)",
                (n,),
            )
            return [r[0] for r in cur.fetchall()]