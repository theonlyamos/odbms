"""Regressions for the fourth review: SQLite row locator, aware timestamps and collation; PostgreSQL
insert privileges and query() result types."""
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import asyncpg
import pytest

from odbms.orms.postgresqldb import PostgresqlDB


@pytest.mark.parametrize('backend_name', ['sqlite'])
async def test_sqlite_single_row_write_with_a_generated_rowid_column(db):
    # PRAGMA table_info leaves generated columns out; this one shadows rowid with the same value on every row.
    await db.query('CREATE TABLE gen (id INTEGER PRIMARY KEY, v INTEGER, rowid INTEGER GENERATED ALWAYS AS (5) VIRTUAL)')
    await db.query('INSERT INTO gen (id, v) VALUES (1, 0), (2, 0), (3, 0)')
    assert await db.update_one('gen', {'id': 1}, {'v': 9}) == 1
    assert await db.query('SELECT id, v FROM gen ORDER BY id') == [
        {'id': 1, 'v': 9}, {'id': 2, 'v': 0}, {'id': 3, 'v': 0}]
    assert await db.delete_one('gen', {'id': 1}) == 1
    assert await db.query('SELECT id FROM gen ORDER BY id') == [{'id': 2}, {'id': 3}]
    assert await db.delete_one('gen', {'v': 0}) == 1
    assert await db.count('gen') == 1


@pytest.mark.parametrize('backend_name', ['sqlite'])
async def test_sqlite_aware_timestamps_compare_by_instant(db):
    plus2 = timezone(timedelta(hours=2))
    await db.query('CREATE TABLE tz (id INTEGER PRIMARY KEY, name TEXT, ts TIMESTAMP)')
    await db.query("INSERT INTO tz (name, ts) VALUES ('raw+2', '2024-01-02T13:00:00+02:00'), "
                   "('naive', '2024-01-02T11:00:00')")
    await db.insert_one('tz', {'name': 'new+2', 'ts': datetime(2024, 1, 2, 13, 0, tzinfo=plus2)})
    await db.insert_one('tz', {'name': 'later', 'ts': datetime(2024, 1, 2, 12, 30, tzinfo=plus2)})  # 10:30 UTC

    utc_11 = datetime(2024, 1, 2, 11, 0, tzinfo=timezone.utc)
    for value in (utc_11, datetime(2024, 1, 2, 13, 0, tzinfo=plus2)):
        rows = await db.find('tz', {'ts': value}, sort='id')
        assert [r['name'] for r in rows] == ['raw+2', 'new+2']
    rows = await db.find('tz', {'ts': {'$in': [utc_11]}}, sort='id')
    assert [r['name'] for r in rows] == ['raw+2', 'new+2']
    # 12:30+02:00 is before 11:00 UTC although its wall-clock text is greater.
    rows = await db.find('tz', {'ts': {'$lt': utc_11}, 'name': {'$ne': 'naive'}})  # naive vs aware: no order
    assert [r['name'] for r in rows] == ['later']
    # Naive datetimes are untouched: stored as given, and only equal to naive values.
    rows = await db.find('tz', {'ts': datetime(2024, 1, 2, 11, 0)})
    assert [r['name'] for r in rows] == ['naive']
    await db.insert_one('tz', {'name': 'naive2', 'ts': datetime(2024, 1, 2, 3, 4, 5)})
    assert await db.query("SELECT ts FROM tz WHERE name = 'naive2'") == [{'ts': '2024-01-02T03:04:05'}]
    # Aware ones are written in UTC, so the stored text sorts by instant.
    rows = await db.find('tz', {'name': {'$in': ['new+2', 'later']}}, sort='ts')
    assert [r['name'] for r in rows] == ['later', 'new+2']


@pytest.mark.parametrize('backend_name', ['sqlite'])
async def test_sqlite_dump_restores_on_a_stock_connection_once_extensions_are_registered(db, tmp_path):
    from odbms.orms.sqlitedb import register_extensions

    await db.query('CREATE TABLE price (id INTEGER PRIMARY KEY, amount TEXT COLLATE ODBMS_DECIMAL)')
    await db.query('CREATE UNIQUE INDEX uq_price_amount ON price (amount)')
    await db.insert_many('price', [{'amount': Decimal('10')}, {'amount': Decimal('2')}])
    source = sqlite3.connect(db.config['database'])
    try:
        dump = '\n'.join(source.iterdump())
    finally:
        source.close()

    stock = sqlite3.connect(tmp_path / 'stock.db')
    try:
        with pytest.raises(sqlite3.OperationalError, match='no such collation sequence: ODBMS_DECIMAL'):
            stock.executescript(dump)
    finally:
        stock.close()

    restored = sqlite3.connect(tmp_path / 'restored.db')
    try:
        register_extensions(restored)
        restored.executescript(dump)
        restored.execute('VACUUM')
        restored.execute('REINDEX')
        assert restored.execute('SELECT amount FROM price ORDER BY amount').fetchall() == [('2',), ('10',)]
        with pytest.raises(sqlite3.IntegrityError):
            restored.execute("INSERT INTO price (amount) VALUES ('2.00')")
    finally:
        restored.close()


@pytest.fixture
async def insert_only(db, settings):
    """A second connection as a role that may INSERT and read the id column, nothing else."""
    role = f'odbms_r4_{uuid.uuid4().hex[:12]}'
    await db.query(f"CREATE ROLE {role} LOGIN PASSWORD 'pw'")
    limited = PostgresqlDB(**{**settings, 'username': role, 'password': 'pw', 'max_size': 2})
    limited.role = role
    try:
        yield limited
    finally:
        await limited.disconnect()
        await db.query(f'DROP OWNED BY {role}')
        await db.query(f'DROP ROLE {role}')


@pytest.mark.parametrize('backend_name', ['postgresql'])
async def test_postgres_generated_id_insert_needs_only_insert_and_select_on_id(db, insert_only):
    await db.query('CREATE TABLE lp (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, secret TEXT)')
    await db.query(f'GRANT INSERT, SELECT (id) ON lp TO {insert_only.role}')
    with pytest.raises(asyncpg.InsufficientPrivilegeError):
        await insert_only.query('SELECT secret FROM lp')
    assert await insert_only.insert_one('lp', {'secret': 'a'}) == 1
    assert await insert_only.insert_one('lp', {'id': None, 'secret': 'b'}) == 2
    assert await insert_only.insert_many('lp', [{'secret': 'c'}, {'secret': 'd'}]) == [3, 4]
    assert await insert_only.insert_one('lp', {'id': -1, 'secret': 'e'}) == -1  # can't meet a generated id
    assert await db.count('lp') == 5


@pytest.mark.parametrize('backend_name', ['postgresql'])
async def test_postgres_insert_only_role_on_tables_without_generated_ids(db, insert_only):
    # No sequence behind id: nothing to keep in step, so no table lock (which INSERT alone doesn't allow).
    await db.query('CREATE TABLE plain (id BIGINT PRIMARY KEY, v INT)')
    await db.query('CREATE TABLE noid (code TEXT PRIMARY KEY, v INT)')
    await db.query(f'GRANT INSERT ON plain, noid TO {insert_only.role}')
    assert await insert_only.insert_one('plain', {'id': 7, 'v': 1}) == 7
    assert await insert_only.insert_one('noid', {'code': 'a', 'v': 1}) is None
    async with insert_only.transaction():  # a failed RETURNING id would have aborted it
        assert await insert_only.insert_one('noid', {'code': 'b', 'v': 2}) is None
        assert await insert_only.insert_one('plain', {'id': 8, 'v': 2}) == 8
    assert await db.count('plain') == 2 and await db.count('noid') == 2


@pytest.mark.parametrize('backend_name', ['postgresql'])
async def test_postgres_query_result_type_follows_the_statement_not_its_text(db):
    await db.query('CREATE TABLE qt (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v TEXT)')
    await db.insert_many('qt', [{'v': 'a'}, {'v': 'b'}])
    assert await db.query('(SELECT 42 AS n)') == [{'n': 42}]
    assert await db.query('/* note */ SELECT 1 AS one') == [{'one': 1}]
    assert await db.query('VALUES (1), (2)') == [{'column1': 1}, {'column1': 2}]
    assert await db.query('TABLE qt ORDER BY id') == [{'id': 1, 'v': 'a'}, {'id': 2, 'v': 'b'}]
    # The word RETURNING in a dollar-quoted string, a comment or a value isn't a RETURNING clause.
    assert await db.query('UPDATE qt SET v = $$RETURNING$$') == 2
    assert await db.query('UPDATE qt SET v = $1 WHERE id = $2', ['x RETURNING y', 1]) == 1
    assert await db.query('DELETE FROM qt /* RETURNING id */ WHERE id = 2') == 1
    assert await db.query("UPDATE qt SET v = 'c' WHERE id = 1 RETURNING v") == [{'v': 'c'}]
    assert await db.query('UPDATE qt SET v = v WHERE id = 99 RETURNING id') == []  # rows, none matched
    assert await db.query("INSERT INTO qt (v) VALUES ('into')") == 1
    assert await db.query("SELECT v FROM qt WHERE v = 'into'") == [{'v': 'into'}]
    assert await db.query('SELECT id, v INTO qt_copy FROM qt') == 2  # creates a table, returns no rows
    assert await db.count('qt_copy') == 2
    # Several statements in one string still run (no rows from any of them).
    await db.query("COMMENT ON TABLE qt IS 'x'; INSERT INTO qt (v) VALUES ('multi')")
    assert await db.count('qt', {'v': 'multi'}) == 1
    await db.query('/* two */ CREATE TABLE m1 (i INT); CREATE TABLE m2 (i INT)')
    assert {'m1', 'm2'} <= set(await db.tables())
