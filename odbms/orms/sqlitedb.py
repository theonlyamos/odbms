"""SQLite backend built on the standard library's sqlite3."""
import asyncio
import re
import sqlite3
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, List

from .sql import Result, SQLDatabase


def _regexp(pattern: str, value: Any) -> bool:
    # Runs Python's re on the database thread: a pathological user-supplied $regex pattern stalls
    # every query on this database. Escape untrusted input (re.escape) or use $like instead.
    return value is not None and re.search(pattern, str(value)) is not None


class SQLiteDB(SQLDatabase):
    """SQLite database.

    ponytail: one connection driven by a single worker thread, so calls never block the event loop
    and never race each other. A transaction holds that connection exclusively: other tasks wait
    until it commits or rolls back, so their writes never land inside it. Under concurrent load
    transactions run one at a time; use a server database if that matters. The exclusive hold is per
    event loop, so don't share one SQLiteDB between threads that each run their own loop and use transactions.
    """

    dbms = 'sqlite'
    unlimited = '-1'

    def __init__(self, database: Any = ':memory:', **kwargs):
        super().__init__(database=str(database), **kwargs)
        self._conn: Any = None
        self._executor: Any = None
        self._open_lock = threading.Lock()
        self._locks: 'weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]' = weakref.WeakKeyDictionary()

    def _open(self) -> sqlite3.Connection:
        with self._open_lock:  # threads running their own loops may open it at the same time
            return self._conn or self._open_locked()

    def _open_locked(self) -> sqlite3.Connection:
        if self._conn is None:
            path = self.config['database']
            is_uri = path.startswith('file:')
            if path != ':memory:' and not is_uri:
                Path(path).parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None, uri=is_uri)
            conn.row_factory = sqlite3.Row
            conn.create_function('REGEXP', 2, _regexp, deterministic=True)
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix='odbms-sqlite')
            self._conn = conn
        return self._conn

    async def connect(self) -> None:
        self._open()

    async def disconnect(self) -> None:
        if self._conn is not None:
            conn, executor = self._conn, self._executor
            self._conn = self._executor = None
            executor.submit(conn.close).result()
            executor.shutdown(wait=True)

    def adapt(self, value: Any) -> Any:
        value = super().adapt(value)
        # sqlite3's implicit datetime adapters are deprecated (Python 3.12); store ISO-8601 text with a
        # 'T' separator. 0.5 also wrote that adapter's 'YYYY-MM-DD HH:MM:SS' layout (datetimes passed
        # straight to the driver); _operator() makes datetime filters match both.
        if isinstance(value, datetime):
            return value.isoformat()
        if isinstance(value, date):
            return value.isoformat()
        if isinstance(value, Decimal):
            return str(value)
        return value

    def _prepare(self, sql: str) -> str:
        return sql.replace('%s', '?')

    def _operator(self, col: str, op: str, value: Any):
        values = value if op in ('$in', '$nin') and isinstance(value, (list, tuple, set, frozenset)) else [value]
        if any(isinstance(v, datetime) for v in values):
            # Rows may hold 'YYYY-MM-DDTHH:MM:SS' or 0.5's 'YYYY-MM-DD HH:MM:SS'; compare in the 'T'
            # layout adapt() binds. ponytail: the REPLACE() skips an index on the column.
            col = f"REPLACE({col}, ' ', 'T')"
        elif op in ('$lt', '$lte', '$gt', '$gte') and isinstance(value, Decimal):
            # Decimals are stored as TEXT (exact); compare them as numbers, not strings. The CAST's
            # NUMERIC affinity converts the bound text too. ponytail: compares as REAL past ~15 digits.
            col = f'CAST({col} AS NUMERIC)'
        return super()._operator(col, op, value)

    async def _primary_key(self, table: str) -> List[str]:
        rows = await self.query(f'PRAGMA table_info({self.q(table)})')
        return [r['name'] for r in sorted(rows, key=lambda r: r['pk']) if r['pk']]

    def _first_row(self, table: str, where: str) -> str:
        return f' WHERE rowid IN (SELECT rowid FROM {self.q(table)}{where} LIMIT 1)'

    def _lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._locks.get(loop)
        if lock is None:
            lock = self._locks[loop] = asyncio.Lock()
        return lock

    @asynccontextmanager
    async def _connection(self):
        # Held for one statement, or from BEGIN to COMMIT/ROLLBACK (see SQLDatabase.begin_transaction).
        async with self._lock():
            yield self._open()

    @staticmethod
    def _run_sync(conn: sqlite3.Connection, sql: str, params: Any, many: bool) -> Result:
        cursor = conn.executemany(sql, params) if many else conn.execute(sql, params or ())
        try:
            rows = [dict(row) for row in cursor.fetchall()] if cursor.description else None
            return Result(rows, cursor.rowcount, cursor.lastrowid)
        finally:
            cursor.close()

    async def _run(self, conn: Any, sql: str, params: Any, many: bool) -> Result:
        return await asyncio.get_running_loop().run_in_executor(
            self._executor, self._run_sync, conn, sql, params, many)

    async def _begin(self, conn: Any) -> None:
        await self._run(conn, 'BEGIN', None, False)

    async def _commit(self, conn: Any) -> None:
        await self._run(conn, 'COMMIT', None, False)

    async def _rollback(self, conn: Any) -> None:
        if conn.in_transaction:  # a failed COMMIT may or may not have ended it
            await self._run(conn, 'ROLLBACK', None, False)

    async def _discard_if_in_transaction(self, conn: Any) -> None:
        # Called while the transaction still holds the connection lock, so nothing else is using it.
        # ponytail: closing loses a ':memory:' database; only reached if ROLLBACK itself failed.
        if conn.in_transaction and conn is self._conn:
            await self.disconnect()

    async def tables(self) -> List[str]:
        rows = await self.query("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        return [r['name'] for r in rows]

    async def columns(self, table: str) -> List[str]:
        rows = await self.query(f'PRAGMA table_info({self.q(table)})')
        return [r['name'] for r in rows]
