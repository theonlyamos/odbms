"""PostgreSQL backend built on asyncpg (works with every asyncio event loop, including Windows')."""
import json
import re
from contextlib import asynccontextmanager
from typing import Any, List, Optional

import asyncpg

from .sql import LoopBoundPool, Result, SQLDatabase, json_default

_ROW_RETURNING = re.compile(r'^\s*(SELECT|VALUES|SHOW|EXPLAIN|TABLE)\b|\bRETURNING\b', re.IGNORECASE)
_LEADING_WITH = re.compile(r'^\s*WITH\b', re.IGNORECASE)
# Quoted identifiers, string literals and comments, blanked out before looking for RETURNING.
_NOISE = re.compile(r"\"(?:[^\"]|\"\")*\"|'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/", re.DOTALL)


def _returns_rows(sql: str) -> Optional[bool]:
    """True/False when the text decides it; None for a WITH statement, which may be a plain write
    even when a data-modifying CTE in it has RETURNING: the server's statement description decides."""
    sql = _NOISE.sub(' ', sql)
    return None if _LEADING_WITH.match(sql) else bool(_ROW_RETURNING.search(sql))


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

    async def _insert(self, sql: str, params: List[Any], data: dict) -> Any:
        rows = (await self._execute(sql + ' RETURNING *', params)).rows
        return rows[0].get('id') if rows else None

    async def insert_one(self, table: str, data: dict) -> Any:
        if not (isinstance(data.get('id'), int) and data['id'] >= 1):
            return await super().insert_one(table, data)  # ids below 1 can't collide with generated ones
        # An explicit id doesn't advance the identity sequence; move it forward past the new id so later
        # generated ids don't collide. Lock, INSERT and setval() share one transaction, so a cancel or
        # error rolls the row back with it. Every insert holds ROW EXCLUSIVE, so SHARE ROW EXCLUSIVE
        # (taken before the INSERT: locking after it would be an upgrade that deadlocks two such
        # transactions) waits for in-flight inserts and holds off new ones until commit, so nothing takes
        # a sequence value between the read and setval(). Reads aren't blocked.
        # ponytail: nextval() called directly, not through an insert, isn't held off; a transaction that
        # already wrote to this table can still deadlock (PostgreSQL aborts one); with CACHE > 1 only this
        # connection's cached values are dropped, other connections may still hand out the explicit id.
        for retry in (True, False):
            try:
                async with self.transaction():
                    await self._execute(f'LOCK TABLE {self.q(table)} IN SHARE ROW EXCLUSIVE MODE')
                    new_id = await super().insert_one(table, data)
                    await self._sync_sequence(table, data['id'])
                return new_id
            except asyncpg.InvalidCachedStatementError:
                # DDL changed the table: asyncpg dropped its cached statements but can't re-prepare
                # inside a transaction. Ours is rolled back, so run it again (an outer one can't be).
                if not retry or self._current_tx() is not None:
                    raise

    async def _sync_sequence(self, table: str, new_id: int) -> None:
        rows = (await self._execute("SELECT pg_get_serial_sequence(%s, 'id') AS s", [self.q(table)])).rows
        seq = rows[0]['s'] if rows else None
        if not seq:
            return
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
        returns_rows = _returns_rows(sql)
        if returns_rows is None:
            # WITH ... UPDATE/INSERT/DELETE without RETURNING: ask the server whether it has columns.
            stmt = await conn.prepare(sql)
            rows = await stmt.fetch(*args)
            if stmt.get_attributes():
                return Result([dict(r) for r in rows], len(rows))
            status = stmt.get_statusmsg()
        elif returns_rows:
            rows = [dict(r) for r in await conn.fetch(sql, *args)]
            return Result(rows, len(rows))
        else:
            status = await conn.execute(sql, *args)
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
