"""PostgreSQL backend built on asyncpg (works with every asyncio event loop, including Windows')."""
import json
import re
from contextlib import asynccontextmanager
from contextvars import ContextVar
from typing import Any, List, Optional

import asyncpg

from .sql import LoopBoundPool, Result, SQLDatabase, json_default

# Whether a statement returns rows is the server's call (its statement description), which costs a
# second round trip. The text decides only where it can't be wrong, whatever is inside strings,
# dollar quotes or comments: a SELECT with no "into" anywhere returns rows; INSERT/UPDATE/DELETE with
# no "returning" anywhere and the utility commands below don't. Leading blanks and -- comments are skipped.
_LEAD = r'^(?:\s|--[^\n]*\n)*'
_SELECT = re.compile(_LEAD + r'SELECT\b(?!.*INTO)', re.IGNORECASE | re.DOTALL)
_NO_ROWS = re.compile(
    _LEAD + r'(?:(?:INSERT|UPDATE|DELETE)\b(?!.*RETURNING)|(?:CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE|COMMENT|SET|RESET'
    r'|BEGIN|START|COMMIT|END|ROLLBACK|SAVEPOINT|RELEASE|LOCK|DO|VACUUM|ANALYZE|REINDEX)\b)', re.IGNORECASE | re.DOTALL)
_returns_rows: ContextVar = ContextVar('odbms_pg_returns_rows', default=False)  # set around our own RETURNING


def _encode_json(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, default=json_default)


async def _init_connection(conn: asyncpg.Connection) -> None:
    for name in ('json', 'jsonb'):
        await conn.set_type_codec(name, encoder=_encode_json, decoder=json.loads, schema='pg_catalog')


class PostgresqlDB(SQLDatabase):
    """PostgreSQL database. Raw query() SQL uses asyncpg's `$1, $2` placeholders."""

    dbms = 'postgresql'
    regex_operator = '~'

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._pool = LoopBoundPool(self._create_pool, lambda pool: pool.close())

    async def _create_pool(self) -> asyncpg.Pool:
        c = self.config
        return await asyncpg.create_pool(
            host=c.get('host', 'localhost'), port=int(c.get('port') or 5432),
            user=c.get('user') or c.get('username'), password=c.get('password'), database=c.get('database'),
            min_size=c.get('min_size', 1), max_size=c.get('max_size', 10), init=_init_connection,
            timeout=c.get('connect_timeout', 10),
        )

    async def connect(self) -> None:
        await self._pool.get()

    async def disconnect(self) -> None:
        await self._pool.close()

    def _prepare(self, sql: str) -> str:
        counter = iter(range(1, 1_000_000))
        return re.sub(r'%s', lambda _: f'${next(counter)}', sql)

    def _first_row(self, table: str, where: str) -> str:
        # FOR UPDATE locks the row first. ctid is only unique within one table, so on a partitioned
        # table it's paired with tableoid. ponytail: a row moved by a concurrent update can still be
        # missed (the outer scan keeps its snapshot); id-keyed lookups skip this path (see _one_row).
        return (f' WHERE (tableoid, ctid) IN (SELECT tableoid, ctid FROM {self.q(table)}{where}'
                f' LIMIT 1 FOR UPDATE)')

    async def _primary_key(self, table: str) -> List[str]:
        rows = await self.query(
            'SELECT a.attname AS name FROM pg_index i JOIN pg_attribute a '
            'ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) '
            'WHERE i.indrelid = to_regclass($1) AND i.indisprimary', [self.q(table)])
        return [r['name'] for r in rows]

    async def _id_is_key(self, table: str) -> bool:
        # Writes to a parent also hit its inheriting tables, which may hold the same ids: no shortcut there.
        if await self.query('SELECT 1 FROM pg_inherits WHERE inhparent = to_regclass($1) LIMIT 1', [self.q(table)]):
            return False
        return await super()._id_is_key(table)

    async def _insert_row(self, table: str, data: dict) -> Any:
        # Least privilege: INSERT alone when the id is given or the table has no id column, plus SELECT
        # on the id column (not on every column, as RETURNING * needs) when the database generates it.
        data = {k: v for k, v in data.items() if not (k == 'id' and v is None)}
        if data:
            marks = ', '.join(['%s'] * len(data))
            sql = f'INSERT INTO {self.q(table)} ({", ".join(self.q(k) for k in data)}) VALUES ({marks})'
        else:
            sql = self._insert_defaults_sql(table)
        params = [self.adapt(v) for v in data.values()]
        # ponytail: one catalog query per generated-id insert, not cached (the table may be recreated).
        # RETURNING id on a table without that column would fail and abort a surrounding transaction.
        if 'id' in data or not await self.query(
                "SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1) AND attname = 'id' "
                'AND NOT attisdropped', [self.q(table)]):
            await self._execute(sql, params)
            return data.get('id')
        token = _returns_rows.set(True)
        try:
            rows = (await self._execute(f'{sql} RETURNING {self.q("id")}', params)).rows
        finally:
            _returns_rows.reset(token)
        return rows[0]['id'] if rows else None

    async def insert_one(self, table: str, data: dict) -> Any:
        # Pinned: the catalog lookups and the INSERT run in the transaction the call started in, or fail.
        with self._pin():
            return await self._insert_one(table, data)

    async def _insert_one(self, table: str, data: dict) -> Any:
        # ids below 1 can't collide with generated ones; without an identity/serial sequence nothing can.
        explicit = isinstance(data.get('id'), int) and data['id'] >= 1
        seq = await self._sequence(table) if explicit else None
        if not seq:
            return await self._insert_row(table, data)
        # An explicit id doesn't advance the identity sequence; move it forward past the new id so later
        # generated ids don't collide. Lock, INSERT and setval() share one transaction, so a cancel or
        # error rolls the row back with it. Every insert holds ROW EXCLUSIVE, so SHARE ROW EXCLUSIVE
        # (taken before the INSERT: locking after it would be an upgrade that deadlocks two such
        # transactions) waits for in-flight inserts and holds off new ones until commit, so nothing takes
        # a sequence value between the read and setval(). Reads aren't blocked.
        # Privileges: that lock mode needs UPDATE, DELETE, TRUNCATE or (PostgreSQL 17) MAINTAIN on the
        # table, INSERT alone only allows ROW EXCLUSIVE, which doesn't hold off other inserts; reading
        # and setting the sequence need SELECT and UPDATE on it. README: "Explicit and generated ids".
        # ponytail: nextval() called directly, not through an insert, isn't held off; a transaction that
        # already wrote to this table can still deadlock (PostgreSQL aborts one); with CACHE > 1 only this
        # connection's cached values are dropped, other connections may still hand out the explicit id
        # (a session can't reach another session's cache: documented in the README, not fixable here).
        for retry in (True, False):
            try:
                async with self.transaction():
                    await self._execute(f'LOCK TABLE {self.q(table)} IN SHARE ROW EXCLUSIVE MODE')
                    new_id = await self._insert_row(table, data)
                    await self._sync_sequence(seq, data['id'])
                return new_id
            except asyncpg.InvalidCachedStatementError:
                # DDL changed the table: asyncpg dropped its cached statements but can't re-prepare
                # inside a transaction. Ours is rolled back, so run it again (an outer one can't be).
                if not retry or self._current_tx() is not None:
                    raise

    async def _sequence(self, table: str) -> Optional[str]:
        rows = (await self._execute("SELECT pg_get_serial_sequence(%s, 'id') AS s", [self.q(table)])).rows
        return rows[0]['s'] if rows else None

    async def _sync_sequence(self, seq: str, new_id: int) -> None:
        # Read the sequence row itself: pg_sequence_last_value() is NULL when is_called is false (never
        # used, or RESTARTed), when the next value is last_value itself, not start + increment.
        s = (await self._execute(f'SELECT last_value, is_called, seqincrement AS inc, seqmax, seqcache '
                                 f'FROM {seq}, pg_sequence WHERE seqrelid = %s::text::regclass', [seq])).rows[0]
        if s['inc'] < 0 or new_id > s['seqmax']:
            return  # descending sequences hand out other ids; past the max nothing more is generated
        next_id = s['last_value'] + (s['inc'] if s['is_called'] else 0)
        if new_id >= next_id:
            await self._execute('SELECT setval(%s::text::regclass, %s::bigint, true)', [seq, new_id])
        elif s['seqcache'] > 1 and s['is_called']:
            # Unchanged position; setval() drops this connection's cached values, which may hold new_id.
            await self._execute('SELECT setval(%s::text::regclass, %s::bigint, true)', [seq, s['last_value']])

    @asynccontextmanager
    async def _connection(self):
        pool = await self._pool.get()
        async with pool.acquire() as conn:
            yield conn

    async def _run(self, conn: Any, sql: str, params: Any, many: bool) -> Result:
        if many:
            await conn.executemany(sql, params)
            return Result(None, len(params))
        args = tuple(params or ())
        if _returns_rows.get() or _SELECT.match(sql):
            rows = [dict(r) for r in await conn.fetch(sql, *args)]
            return Result(rows, len(rows))
        if _NO_ROWS.match(sql):
            status = await conn.execute(sql, *args)
        else:
            try:
                stmt = await conn.prepare(sql)
            except asyncpg.PostgresSyntaxError as e:
                # Several statements in one string can't be prepared; none of their rows were ever
                # returned. Outside a transaction the failed prepare changed nothing: run them as before.
                if args or conn.is_in_transaction() or 'multiple commands' not in str(e):
                    raise
                status = await conn.execute(sql)
            else:
                rows = await stmt.fetch(*args)
                if stmt.get_attributes():  # the statement has result columns, even if no row came back
                    return Result([dict(r) for r in rows], len(rows))
                status = stmt.get_statusmsg()
        last = status.rsplit(' ', 1)[-1] if status else ''
        return Result(None, int(last) if last.isdigit() else 0)

    async def _begin(self, conn: Any) -> None:
        await conn.execute('BEGIN')

    async def _commit(self, conn: Any) -> None:
        await conn.execute('COMMIT')

    async def _rollback(self, conn: Any) -> None:
        await conn.execute('ROLLBACK')

    async def tables(self) -> List[str]:
        rows = await self.query(
            'SELECT table_name AS name FROM information_schema.tables WHERE table_schema = current_schema()')
        return [r['name'] for r in rows]

    async def columns(self, table: str) -> List[str]:
        rows = await self.query(
            'SELECT column_name AS name FROM information_schema.columns '
            'WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position', [table])
        return [r['name'] for r in rows]
