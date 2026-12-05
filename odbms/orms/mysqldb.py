"""MySQL backend built on aiomysql."""
from contextlib import asynccontextmanager
from typing import Any, List, Optional, Union

import aiomysql
from pydantic import BaseModel
from pymysql.constants import CLIENT

from .sql import LoopBoundPool, Result, SQLDatabase


class MysqlDB(SQLDatabase):
    """MySQL database. Raw query() SQL uses `%s` / `%(name)s` placeholders."""

    dbms = 'mysql'
    unlimited = '18446744073709551615'

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._pool = LoopBoundPool(self._create_pool, self._close_pool)

    @staticmethod
    async def _close_pool(pool) -> None:
        pool.close()
        await pool.wait_closed()

    async def _create_pool(self):
        c = self.config
        return await aiomysql.create_pool(
            host=c.get('host', 'localhost'), port=int(c.get('port') or 3306),
            user=c.get('user') or c.get('username'), password=c.get('password') or '', db=c.get('database'),
            minsize=c.get('min_size', 1), maxsize=c.get('max_size', 10), autocommit=True, charset='utf8mb4',
            # FOUND_ROWS: UPDATE reports matched rows (like the other backends), not just changed ones.
            client_flag=CLIENT.FOUND_ROWS, connect_timeout=c.get('connect_timeout', 10),
            # Don't turn "table already exists"-style notes from IF [NOT] EXISTS DDL into Python warnings.
            init_command='SET SESSION sql_notes = 0',
        )

    def _mark(self, value: Any) -> str:
        # A list or dict lives in a JSON column, and MySQL compares JSON with a string as two different
        # things: tags = '["a"]' matches nothing. Compared as JSON it matches, whatever the key order.
        if isinstance(value, (dict, list, tuple, set, frozenset, BaseModel)):
            return 'CAST(%s AS JSON)'
        return '%s'

    async def connect(self) -> None:
        await self._pool.get()

    async def disconnect(self) -> None:
        await self._pool.close()

    async def _one_row(self, table: str, conditions: Any, where: str) -> str:
        # UPDATE/DELETE take LIMIT natively, so no key lookup: information_schema shows the permanent
        # table even when a session TEMPORARY table of the same name shadows it.
        return f'{where} LIMIT 1'

    async def _primary_key(self, table: str) -> List[str]:
        rows = await self.query(
            'SELECT column_name AS name FROM information_schema.key_column_usage WHERE table_schema = DATABASE() '
            "AND table_name = %s AND constraint_name = 'PRIMARY' ORDER BY ordinal_position", [table])
        return [r['name'] for r in rows]

    def _insert_defaults_sql(self, table: str) -> str:
        return f'INSERT INTO {self.q(table)} () VALUES ()'

    @asynccontextmanager
    async def _connection(self):
        pool = await self._pool.get()
        async with pool.acquire() as conn:
            yield conn

    async def _run(self, conn: Any, sql: str, params: Any, many: bool) -> Result:
        async with conn.cursor(aiomysql.DictCursor) as cur:
            if many:
                await cur.executemany(sql, params)
            else:
                await cur.execute(sql, params)
            rows = list(await cur.fetchall()) if cur.description else None
            return Result(rows, cur.rowcount, cur.lastrowid)

    async def _begin(self, conn: Any) -> None:
        await conn.begin()

    async def _commit(self, conn: Any) -> None:
        await conn.commit()

    async def _rollback(self, conn: Any) -> None:
        await conn.rollback()

    async def create_index(self, table: str, columns: Union[str, List[str]], unique: bool = False,
                           name: Optional[str] = None) -> None:
        columns = [columns] if isinstance(columns, str) else list(columns)
        name = name or f"{'uq' if unique else 'ix'}_{table}_{'_'.join(columns)}"
        cols = ', '.join(self.q(c) for c in columns)
        try:  # MySQL has no CREATE INDEX IF NOT EXISTS
            await self._execute(f'CREATE {"UNIQUE " if unique else ""}INDEX {self.q(name)} ON {self.q(table)} ({cols})')
        except aiomysql.OperationalError as exc:
            if exc.args[0] != 1061:  # ER_DUP_KEYNAME
                raise

    async def tables(self) -> List[str]:
        rows = await self.query(
            'SELECT table_name AS name FROM information_schema.tables WHERE table_schema = DATABASE()')
        return [r['name'] for r in rows]

    async def columns(self, table: str) -> List[str]:
        rows = await self.query(
            'SELECT column_name AS name FROM information_schema.columns '
            'WHERE table_schema = DATABASE() AND table_name = %s ORDER BY ordinal_position', [table])
        return [r['name'] for r in rows]
