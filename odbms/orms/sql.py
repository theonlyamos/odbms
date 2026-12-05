"""Shared implementation for the SQL backends (SQLite, PostgreSQL, MySQL).

Builder methods always emit `%s` placeholders; each backend converts them to its own style
in _prepare(). Raw SQL passed to query() is sent to the driver untouched.
"""
import asyncio
import json
import threading
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple, Union

from bson import ObjectId
from pydantic import BaseModel

from ..database import Conditions, Database, Sort, Transaction, normalize_sort
from ..query_utils import SQLIdentifier

_COMPARISONS = {'$eq': '=', '$lt': '<', '$lte': '<=', '$gt': '>', '$gte': '>='}
_pinned: ContextVar = ContextVar('odbms_pinned', default=None)  # (db, transaction) a multi-statement operation runs in
_ENDED = "The transaction this operation started in has ended; it was not run outside that transaction"


def json_default(value: Any) -> Any:
    """json.dumps fallback for the types models commonly hold."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (Decimal, ObjectId)):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, BaseModel):
        return value.model_dump(mode='json')
    if isinstance(value, (set, frozenset)):
        return list(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def to_number(value: Any) -> Union[int, float]:
    if value is None:
        return 0
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


@dataclass
class Result:
    rows: Optional[List[Dict[str, Any]]]
    rowcount: int
    lastrowid: Any = None


class SQLDatabase(Database):
    """Common SQL logic. Subclasses provide the driver-specific hooks at the bottom."""

    regex_operator = 'REGEXP'

    def q(self, identifier: str) -> str:
        return SQLIdentifier.quote_identifier(identifier, self.dbms)

    def adapt(self, value: Any) -> Any:
        """Convert a Python value into something the driver can bind."""
        if isinstance(value, Enum):
            value = value.value
        if isinstance(value, ObjectId):
            return str(value)
        if isinstance(value, BaseModel):
            value = value.model_dump(mode='json')
        if isinstance(value, (dict, list, tuple, set, frozenset)):
            return json.dumps(value, default=json_default)
        return value

    def _mark(self, value: Any) -> str:
        """The placeholder a filter compares a column with."""
        return '%s'

    # WHERE / ORDER BY / LIMIT builders ---------------------------------------------
    def where(self, conditions: Conditions) -> Tuple[str, List[Any]]:
        if not conditions:
            return '', []
        sql, params = self._where_and(conditions)
        return f' WHERE {sql}', params

    def _where_and(self, conditions: Dict[str, Any]) -> Tuple[str, List[Any]]:
        parts: List[str] = []
        params: List[Any] = []
        for key, value in conditions.items():
            if key in ('$or', '$and', '$nor'):
                if not isinstance(value, (list, tuple)) or not value:
                    raise ValueError(f"{key} expects a non-empty list of conditions")
                subs = [self._where_and(c) for c in value]
                if key == '$nor':
                    # NOT(NULL) is NULL, which would drop rows MongoDB's $nor keeps; treat unknown as false.
                    parts.append(' AND '.join(f'NOT COALESCE(({s}), FALSE)' for s, _ in subs))
                else:
                    joined = (' AND ' if key == '$and' else ' OR ').join(f'({s})' for s, _ in subs)
                    parts.append(f'({joined})')
                for _, p in subs:
                    params.extend(p)
                continue
            if key.startswith('$'):
                raise ValueError(f"Unsupported top-level operator: {key}")
            column = self.q('id' if key == '_id' else key)
            if isinstance(value, dict) and value and all(str(k).startswith('$') for k in value):
                items = value.items()
            else:
                items = [('$eq', value)]
            for op, operand in items:
                sql, p = self._operator(column, op, operand)
                parts.append(sql)
                params.extend(p)
        return ' AND '.join(parts) or '1=1', params

    def _operator(self, col: str, op: str, value: Any) -> Tuple[str, List[Any]]:
        if op == '$eq':
            if value is None:
                return f'{col} IS NULL', []
            return f'{col} = {self._mark(value)}', [self.adapt(value)]
        if op == '$ne':
            if value is None:
                return f'{col} IS NOT NULL', []
            # MongoDB's $ne also matches missing/null values; mirror that.
            return f'({col} <> {self._mark(value)} OR {col} IS NULL)', [self.adapt(value)]
        if op in _COMPARISONS:
            return f'{col} {_COMPARISONS[op]} %s', [self.adapt(value)]
        if op in ('$in', '$nin'):
            if isinstance(value, (str, bytes, dict)) or not hasattr(value, '__iter__'):
                raise TypeError(f"{op} expects a list of values, got {type(value).__name__}")
            values = list(value)
            has_null = any(v is None for v in values)
            values = [v for v in values if v is not None]
            marks = ', '.join(self._mark(v) for v in values)
            params = [self.adapt(v) for v in values]
            # SQL's IN never matches NULL; MongoDB's $in: [None] matches missing/null values.
            if op == '$in':
                parts = ([f'{col} IN ({marks})'] if values else []) + ([f'{col} IS NULL'] if has_null else [])
                return (f'({" OR ".join(parts)})' if parts else '1=0'), params
            if has_null:
                return (f'({col} IS NOT NULL AND {col} NOT IN ({marks}))' if values else f'{col} IS NOT NULL'), params
            return (f'({col} NOT IN ({marks}) OR {col} IS NULL)' if values else '1=1'), params
        if op == '$exists':
            return f'{col} IS {"NOT " if value else ""}NULL', []
        if op == '$like':
            return f'{col} LIKE %s', [value]
        if op == '$ilike':
            return f'LOWER({col}) LIKE LOWER(%s)', [value]
        if op == '$regex':
            return f'{col} {self.regex_operator} %s', [value]
        raise ValueError(f"Unsupported operator: {op}")

    def order_by(self, sort: Sort) -> str:
        pairs = normalize_sort(sort)
        if not pairs:
            return ''
        return ' ORDER BY ' + ', '.join(f'{self.q(f)} {"ASC" if d == 1 else "DESC"}' for f, d in pairs)

    unlimited = 'ALL'  # what goes after LIMIT when only OFFSET is wanted

    def limit_offset(self, limit: Optional[int], skip: int) -> str:
        if limit is None and not skip:
            return ''
        sql = f' LIMIT {int(limit) if limit is not None else self.unlimited}'
        return sql + (f' OFFSET {int(skip)}' if skip else '')

    def columns_sql(self, projection: Optional[List[str]]) -> str:
        return ', '.join(self.q(c) for c in projection) if projection else '*'

    # Execution ---------------------------------------------------------------------
    async def _execute(self, sql: str, params: Any = None, many: bool = False, raw: bool = False) -> Result:
        if not raw:
            sql = self._prepare(sql)
        if isinstance(params, list) and not many:
            params = tuple(params)
        tx = self._current_tx()
        pin = _pinned.get()
        if pin is not None and pin[0] is self and pin[1] is not tx:
            # An earlier statement of this operation ran in a transaction that another task (e.g. a parent
            # rolling back while this child runs) has ended since: don't finish the operation outside it.
            raise RuntimeError(_ENDED)
        if tx is not None:
            # Tasks spawned inside a transaction inherit it; one statement at a time on its connection.
            async with tx.lock:
                if tx.active:
                    return await self._run(tx.conn, sql, params or None, many)
            # Commit/rollback ran while this statement waited for the lock. It was issued inside the
            # transaction, so running it now would autocommit a write the caller expects to be undoable.
            raise RuntimeError(_ENDED)
        async with self._connection() as conn:
            return await self._run(conn, sql, params or None, many)

    async def query(self, query: str, params: Any = None) -> Any:
        """Run raw SQL with the driver's own placeholder style.

        Returns a list of row dicts for statements that produce rows, otherwise the affected row count.
        """
        result = await self._execute(query, params, raw=True)
        return result.rows if result.rows is not None else result.rowcount

    @contextmanager
    def _pin(self):
        """Bind every statement of a multi-statement operation to the transaction it starts in.

        Between two statements another task can end that transaction; the next statement then raises
        (see _execute) instead of running in autocommit. Outside a transaction this does nothing.
        """
        tx, pin = self._current_tx(), _pinned.get()
        if tx is None or (pin is not None and pin[0] is self):  # nothing to bind to / the outer pin holds
            yield
            return
        token = _pinned.set((self, tx))
        try:
            yield
        finally:
            _pinned.reset(token)

    # CRUD --------------------------------------------------------------------------
    async def find(self, table: str, conditions: Conditions = None, skip: int = 0, limit: Optional[int] = None,
                   sort: Sort = None, projection: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        where, params = self.where(conditions)
        sql = (f'SELECT {self.columns_sql(projection)} FROM {self.q(table)}{where}'
               f'{self.order_by(sort)}{self.limit_offset(limit, skip)}')
        return (await self._execute(sql, params)).rows or []

    async def find_one(self, table: str, conditions: Conditions = None, projection: Optional[List[str]] = None,
                       sort: Sort = None) -> Optional[Dict[str, Any]]:
        rows = await self.find(table, conditions, limit=1, sort=sort, projection=projection)
        return rows[0] if rows else None

    async def insert_one(self, table: str, data: Dict[str, Any]) -> Any:
        data = dict(data)
        if data.get('id') is None:
            data.pop('id', None)
        if data:
            cols = ', '.join(self.q(k) for k in data)
            marks = ', '.join(['%s'] * len(data))
            sql = f'INSERT INTO {self.q(table)} ({cols}) VALUES ({marks})'
        else:
            sql = self._insert_defaults_sql(table)
        return await self._insert(sql, [self.adapt(v) for v in data.values()], data)

    async def _insert(self, sql: str, params: List[Any], data: Dict[str, Any]) -> Any:
        result = await self._execute(sql, params)
        if 'id' not in data or (data['id'] == 0 and self.dbms == 'mysql' and result.lastrowid):
            return result.lastrowid  # MySQL's AUTO_INCREMENT allocates an id for an explicit 0
        return data['id']

    def _insert_defaults_sql(self, table: str) -> str:
        return f'INSERT INTO {self.q(table)} DEFAULT VALUES'

    async def insert_many(self, table: str, data: List[Dict[str, Any]]) -> List[Any]:
        # ponytail: one INSERT per row inside a transaction so every id comes back on every backend;
        # switch to multi-row INSERT ... RETURNING if bulk-load speed ever matters.
        if not data:
            return []
        async with self.transaction():
            # Pinned to this transaction: if another task ends it (e.g. a parent rolling back while
            # this child runs), the remaining rows fail instead of autocommitting outside it.
            with self._pin():
                return [await self.insert_one(table, row) for row in data]

    async def _update(self, table: str, conditions: Conditions, data: Dict[str, Any], upsert: bool, one: bool,
                      on_insert: Conditions = None) -> int:
        data = {k: v for k, v in data.items() if k not in ('id', '_id')}
        if not data:
            raise ValueError("No data to update")
        sets = ', '.join(f'{self.q(k)} = %s' for k in data)
        where, where_params = self.where(conditions)
        # Pinned: the key lookup, the UPDATE and the upsert's INSERT all run in the transaction the call
        # started in, or the call fails. (A native upsert can't replace this: ON CONFLICT / ON DUPLICATE
        # KEY need a unique index on the filter, which is an arbitrary condition here.)
        with self._pin():
            sql = f'UPDATE {self.q(table)} SET {sets}' + (
                await self._one_row(table, conditions, where) if one else where)
            count = (await self._execute(sql, [self.adapt(v) for v in data.values()] + where_params)).rowcount
            # ponytail: update-then-insert, so two concurrent upserts with the same filter can both insert.
            # Back the filter with a unique index if that matters (the insert then fails instead).
            if count == 0 and upsert:
                await self.insert_one(table, {**_equalities(conditions), **(on_insert or {}), **data})
        return count

    async def update_one(self, table: str, conditions: Conditions, data: Dict[str, Any], upsert: bool = False,
                         on_insert: Conditions = None) -> int:
        return await self._update(table, conditions, data, upsert, one=True, on_insert=on_insert)

    async def update_many(self, table: str, conditions: Conditions, data: Dict[str, Any], upsert: bool = False,
                          on_insert: Conditions = None) -> int:
        return await self._update(table, conditions, data, upsert, one=False, on_insert=on_insert)

    async def delete_one(self, table: str, conditions: Conditions) -> int:
        where, params = self.where(conditions)
        with self._pin():  # the key lookup and the DELETE share the transaction the call started in
            sql = f'DELETE FROM {self.q(table)}' + await self._one_row(table, conditions, where)
            return (await self._execute(sql, params)).rowcount

    async def delete_many(self, table: str, conditions: Conditions) -> int:
        where, params = self.where(conditions)
        return (await self._execute(f'DELETE FROM {self.q(table)}{where}', params)).rowcount

    async def count(self, table: str, conditions: Conditions = None) -> int:
        where, params = self.where(conditions)
        rows = (await self._execute(f'SELECT COUNT(*) AS n FROM {self.q(table)}{where}', params)).rows
        return int(rows[0]['n']) if rows else 0

    async def sum(self, table: str, column: str, conditions: Conditions = None) -> Union[int, float]:
        where, params = self.where(conditions)
        sql = f'SELECT SUM({self.q(column)}) AS total FROM {self.q(table)}{where}'
        rows = (await self._execute(sql, params)).rows
        return to_number(rows[0]['total']) if rows else 0

    # Schema ------------------------------------------------------------------------
    async def drop_table(self, table: str) -> None:
        await self._execute(f'DROP TABLE IF EXISTS {self.q(table)}')

    async def create_index(self, table: str, columns: Union[str, List[str]], unique: bool = False,
                           name: Optional[str] = None) -> None:
        columns = [columns] if isinstance(columns, str) else list(columns)
        name = name or f"{'uq' if unique else 'ix'}_{table}_{'_'.join(columns)}"
        cols = ', '.join(self.q(c) for c in columns)
        await self._execute(
            f'CREATE {"UNIQUE " if unique else ""}INDEX IF NOT EXISTS {self.q(name)} ON {self.q(table)} ({cols})')

    async def table_exists(self, table: str) -> bool:
        return table in await self.tables()

    async def tables(self) -> List[str]:
        raise NotImplementedError

    async def columns(self, table: str) -> List[str]:
        raise NotImplementedError

    # Transactions ------------------------------------------------------------------
    async def begin_transaction(self) -> None:
        if self._current_tx() is not None:
            raise RuntimeError("A transaction is already in progress")
        cm = self._connection()
        conn = await cm.__aenter__()
        begin = asyncio.ensure_future(self._begin(conn))
        try:
            await asyncio.shield(begin)
        except BaseException:
            # Cancelled mid-BEGIN: SQLite's worker thread may still be running it. Wait for it and undo
            # it before releasing the connection, shielded so a second cancel can't skip the cleanup.
            await asyncio.shield(asyncio.ensure_future(self._abort_begin(begin, conn, cm)))
            raise
        self._tx.set(Transaction(conn, cm))

    async def _abort_begin(self, begin: asyncio.Future, conn: Any, cm: Any) -> None:
        try:
            await asyncio.wait([begin])
            if not begin.cancelled() and begin.exception() is None:
                try:
                    await self._rollback(conn)
                except Exception:
                    await self._discard_if_in_transaction(conn)
        finally:
            await cm.__aexit__(None, None, None)

    async def commit(self) -> None:
        await self._end(self._pop_tx(), commit=True)

    async def rollback(self) -> None:
        await self._end(self._pop_tx(), commit=False)

    async def _end(self, tx: Transaction, commit: bool) -> None:
        # tx is already popped from the caller's context, so it must be settled and its connection
        # released even if the caller is cancelled (e.g. while waiting on tx.lock): run it as its
        # own task and, on cancel, wait for it before re-raising.
        end = asyncio.ensure_future(self._settle(tx, commit))
        try:
            await asyncio.shield(end)
        except asyncio.CancelledError:
            await asyncio.wait([end])
            if not end.cancelled():
                end.exception()  # mark retrieved; the caller sees the cancellation
            raise

    async def _settle(self, tx: Transaction, commit: bool) -> None:
        # Under the statement lock: in-flight statements from child tasks finish first, and later
        # ones see the transaction inactive and get their own connection.
        async with tx.lock:
            if not tx.active:  # another task (e.g. a child that inherited it) already ended it and
                # released the connection, which may now belong to a later transaction: don't touch it.
                raise RuntimeError("No transaction in progress")
            tx.active = False
            try:
                if commit:
                    await self._commit(tx.conn)
                else:
                    await self._rollback(tx.conn)
            except BaseException:
                # A failed COMMIT (e.g. a deferred foreign key) can leave the transaction open on
                # SQLite; never hand that connection to the next caller.
                try:
                    await self._rollback(tx.conn)
                except Exception:
                    pass
                await self._discard_if_in_transaction(tx.conn)
                raise
            finally:
                await tx.cm.__aexit__(None, None, None)

    async def _one_row(self, table: str, conditions: Conditions, where: str) -> str:
        # An id lookup on a table whose sole primary key is id hits at most one row: no row-limiting
        # subquery needed (and on PostgreSQL that also avoids ctid lookups missing rows a concurrent
        # update moved). Raw tables keyed on e.g. (id, site) take the LIMIT 1 path. The key is looked up
        # on every call, not cached, so a table recreated with another key through raw DDL is seen.
        # ponytail: one catalog query per id-keyed write; DDL landing between it and the write isn't covered.
        ids = [v for k, v in (conditions or {}).items() if k in ('id', '_id')]
        if ids and ids[0] is not None and not isinstance(ids[0], dict) and await self._id_is_key(table):
            return where
        return self._first_row(table, where)

    async def _id_is_key(self, table: str) -> bool:
        return await self._primary_key(table) == ['id']

    # Driver hooks ------------------------------------------------------------------
    def _prepare(self, sql: str) -> str:
        """Convert builder placeholders (%s) to the driver's style."""
        return sql

    async def _primary_key(self, table: str) -> List[str]:
        """Primary key column names of table ([] when it has none or doesn't exist)."""
        raise NotImplementedError

    def _first_row(self, table: str, where: str) -> str:
        """WHERE clause restricting an UPDATE/DELETE to the first matching row."""
        raise NotImplementedError

    def _connection(self):
        """Async context manager yielding a driver connection."""
        raise NotImplementedError

    async def _run(self, conn: Any, sql: str, params: Any, many: bool) -> Result:
        raise NotImplementedError

    async def _begin(self, conn: Any) -> None:
        raise NotImplementedError

    async def _commit(self, conn: Any) -> None:
        raise NotImplementedError

    async def _rollback(self, conn: Any) -> None:
        raise NotImplementedError

    async def _discard_if_in_transaction(self, conn: Any) -> None:
        """Close conn if it is still inside a transaction after a failed commit/rollback.

        No-op by default: asyncpg and aiomysql pools roll back or close such connections on release.
        """


class LoopBoundPool:
    """Creates a driver pool lazily, once per running event loop, and closes it with that loop.

    Async pools are tied to the loop they were created on. Creating them on first use means
    DBMS.initialize() can be called from sync code, and code that calls asyncio.run() several
    times (or pytest-asyncio's per-test loops) keeps working. Each loop (so each thread running
    its own loop) gets its own pool. A suspended async generator is registered with the loop;
    asyncio.run()/Runner close it at shutdown, which closes the pool while the loop can still run
    the cleanup.

    ponytail: every asyncio.run() therefore opens and closes a fresh pool, which is what the sync
    wrappers (Model.create_table() outside a loop, ...) pay per call. Keep one long-lived loop for
    hot paths.
    """

    def __init__(self, factory, closer):
        self._factory = factory
        self._closer = closer
        self._pools: Dict[asyncio.AbstractEventLoop, Tuple[asyncio.Future, Any]] = {}
        self._closing: set = set()  # close() cleanups still running on the loop that called it
        self._remote: Dict[Any, asyncio.AbstractEventLoop] = {}  # ... and those scheduled on other threads' loops
        self._lock = threading.Lock()

    async def get(self):
        loop = asyncio.get_running_loop()
        with self._lock:
            entry = self._pools.get(loop)
            created = entry is None
            if created:
                task = loop.create_task(self._factory())
                entry = self._pools[loop] = (task, self._close_with_loop(loop, task))
        task, guard = entry
        if created:
            await guard.__anext__()  # registers the generator with the loop; doesn't suspend
        try:
            return await asyncio.shield(task)
        except BaseException:
            # Creation failed (or was cancelled): forget it so the next call retries. A caller
            # cancelled while waiting on a healthy pool must not close it for everyone else.
            if task.done() and (task.cancelled() or task.exception() is not None):
                with self._lock:
                    owned = self._pools.get(loop, (None,))[0] is task
                    if owned:
                        del self._pools[loop]
                if owned:  # otherwise close() already owns (and is closing) the guard
                    await guard.aclose()
            raise

    async def _close_with_loop(self, loop: asyncio.AbstractEventLoop, task: asyncio.Future):
        try:
            yield
        finally:
            with self._lock:
                if self._pools.get(loop, (None,))[0] is task:
                    del self._pools[loop]
            if not task.done():
                # close() while the pool is still being created: let creation finish, then close
                # what it produced (cancelling could leak connections the driver already opened).
                await asyncio.wait([task])
            if not task.cancelled() and task.exception() is None:
                await self._closer(task.result())

    async def close(self) -> None:
        """Close every pool: directly for the current loop, on their own loop for those of loops still
        running in other threads, and return once all of them are closed. Pools of loops that already
        shut down were closed then.

        ponytail: waits for the other loops to run the cleanup; one that is blocked (not awaiting)
        holds this call until it resumes. A loop that shuts down first closes its pool itself.
        """
        current = asyncio.get_running_loop()
        with self._lock:
            entries = list(self._pools.items())
            self._pools.clear()
            for loop, (_, guard) in entries:
                if loop is current:
                    task = asyncio.ensure_future(_aclose(guard))
                    self._closing.add(task)
                    task.add_done_callback(self._closing.discard)
                elif loop.is_running():
                    self._remote[asyncio.run_coroutine_threadsafe(_aclose(guard), loop)] = loop
            self._remote = {f: l for f, l in self._remote.items() if not f.done()}
            mine = [t for t in self._closing if t.get_loop() is current]
            remote = list(self._remote.items())  # also those an earlier close() scheduled
        # Shielded: a cancelled close() can't stop a cleanup halfway (leaving the pool open with
        # nothing left to close it); a later close() waits for it instead.
        for task in mine:
            await asyncio.shield(task)
        for future, loop in remote:
            # Polled, not awaited outright: a loop that shut down before running the cleanup never
            # completes the future (it closed the pool through the guard at shutdown instead).
            while not future.done() and not loop.is_closed():
                await asyncio.sleep(0.01)
            if future.done() and not future.cancelled():
                future.result()


async def _aclose(agen) -> None:
    await agen.aclose()


def _equalities(conditions: Conditions) -> Dict[str, Any]:
    """Plain field=value pairs from a filter, used as the base row for upserts."""
    out = {}
    for key, value in (conditions or {}).items():
        if key == '$and' and isinstance(value, (list, tuple)):
            for sub in value:
                out.update(_equalities(sub))
            continue
        if key.startswith('$'):
            continue
        key = 'id' if key == '_id' else key
        if isinstance(value, dict) and value and all(str(k).startswith('$') for k in value):
            if '$eq' in value:
                out[key] = value['$eq']
            continue
        out[key] = value
    return out
