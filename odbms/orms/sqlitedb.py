"""SQLite backend built on the standard library's sqlite3."""
import asyncio
import re
import sqlite3
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, List, Optional

from .sql import Result, SQLDatabase


def _regexp(pattern: str, value: Any) -> bool:
    # Runs Python's re on the database thread: a pathological user-supplied $regex pattern stalls
    # every query on this database. Escape untrusted input (re.escape) or use $like instead.
    return value is not None and re.search(pattern, str(value)) is not None


def _decimal_key(text: str):
    try:
        d = Decimal(text)
        if d.is_finite():
            return 0, d
    except InvalidOperation:
        pass
    return 1, text  # not a number: after all numbers, in text order


def _decimal_collation(a: str, b: str) -> int:
    """ODBMS_DECIMAL: compares Decimal text by value, so '5' = '5.00' and '2' < '10'."""
    a, b = _decimal_key(a), _decimal_key(b)
    return (a > b) - (a < b)


def _utc(value: datetime) -> datetime:
    """Aware datetimes at offset +00:00, so the same instant is the same text; naive ones unchanged."""
    return value.astimezone(timezone.utc) if value.utcoffset() is not None else value


def _timestamp(value: Any) -> Any:
    """ODBMS_TS: one layout for every stored timestamp ('T', microseconds, aware ones in UTC), so text
    order is time order and 13:00+02:00 equals 11:00+00:00. Naive and aware values stay different."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return value
    return _utc(value).isoformat(timespec='microseconds') if isinstance(value, datetime) else value


def register_extensions(conn: sqlite3.Connection) -> None:
    """Register what odbms tables and queries need on a sqlite3 connection: the ODBMS_DECIMAL collation
    (Decimal columns are declared with it), and the REGEXP and ODBMS_TS functions.

    SQLiteDB does this for its own connection. Call it on any other sqlite3 connection that restores a
    dump, runs VACUUM/REINDEX or reads or writes Decimal columns; without it SQLite raises
    'no such collation sequence: ODBMS_DECIMAL'.
    """
    conn.create_function('REGEXP', 2, _regexp, deterministic=True)
    conn.create_function('ODBMS_TS', 1, _timestamp, deterministic=True)
    conn.create_collation('ODBMS_DECIMAL', _decimal_collation)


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

    JOURNAL_MODES = ('DELETE', 'TRUNCATE', 'PERSIST', 'MEMORY', 'WAL', 'OFF')

    def __init__(self, database: Any = ':memory:', busy_timeout: Optional[int] = None,
                 journal_mode: Optional[str] = None, **kwargs):
        """busy_timeout: milliseconds to wait for another connection's lock (SQLite's default here is 5000).
        journal_mode: e.g. 'WAL', so other connections and processes can read while this one writes."""
        if busy_timeout is not None and (isinstance(busy_timeout, bool) or not isinstance(busy_timeout, int)
                                         or busy_timeout < 0):
            raise ValueError(f'busy_timeout must be a number of milliseconds, 0 or more (got {busy_timeout!r})')
        if journal_mode is not None:
            if str(journal_mode).upper() not in self.JOURNAL_MODES:
                raise ValueError(f"journal_mode must be one of {', '.join(self.JOURNAL_MODES)} (got {journal_mode!r})")
            journal_mode = str(journal_mode).upper()
        self._busy_timeout, self._journal_mode = busy_timeout, journal_mode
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
            timeout = 5.0 if self._busy_timeout is None else self._busy_timeout / 1000
            conn = sqlite3.connect(path, timeout=timeout, check_same_thread=False, isolation_level=None, uri=is_uri)
            try:
                conn.row_factory = sqlite3.Row
                register_extensions(conn)
                if self._journal_mode:
                    conn.execute(f'PRAGMA journal_mode={self._journal_mode}').close()
            except BaseException:
                conn.close()
                raise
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
        # Aware datetimes are written in UTC, so ORDER BY on the stored text is time order; rows written
        # earlier with another offset still match filters (ODBMS_TS converts them) but sort by wall clock.
        if isinstance(value, datetime):
            return _utc(value).isoformat()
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
            # Rows may hold 'YYYY-MM-DDTHH:MM:SS[.ffffff]' or 0.5's 'YYYY-MM-DD HH:MM:SS[.fff]'; bring both
            # sides to one layout. ponytail: a Python call per row, and it skips an index on the column.
            col = f'ODBMS_TS({col})'
            value = [_timestamp(v) for v in values] if values is value else _timestamp(value)
        elif any(isinstance(v, Decimal) for v in values):
            # Decimals are stored as TEXT (exact). The collation compares them by value; Decimal columns
            # declare it too (model.py), which also covers unique indexes and ORDER BY.
            col = f'{col} COLLATE ODBMS_DECIMAL'
        return super()._operator(col, op, value)

    async def _primary_key(self, table: str) -> List[str]:
        rows = await self.query(f'PRAGMA table_info({self.q(table)})')
        return [r['name'] for r in sorted(rows, key=lambda r: r['pk']) if r['pk']]

    async def _one_row(self, table: str, conditions: Any, where: str) -> str:
        # Locate the row by its rowid under a name no column shadows (a column may be called rowid).
        # table_xinfo, not table_info: that one leaves out generated columns, which shadow rowid too.
        # A WITHOUT ROWID table has none, but its primary key is NOT NULL and unique.
        cols = await self.query(f'PRAGMA table_xinfo({self.q(table)})')
        names = {c['name'].lower() for c in cols}
        key = next((a for a in ('rowid', '_rowid_', 'oid') if a not in names), None)
        if key:
            try:
                await self.query(f'SELECT {key} FROM {self.q(table)} LIMIT 0')
            except sqlite3.OperationalError:  # WITHOUT ROWID
                key = None
        if not key:
            key = ', '.join(self.q(c['name']) for c in sorted(cols, key=lambda c: c['pk']) if c['pk'])
            if not key:
                raise ValueError(f'{table}: every rowid alias is a column and there is no primary key')
        return f' WHERE ({key}) IN (SELECT {key} FROM {self.q(table)}{where} LIMIT 1)'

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
