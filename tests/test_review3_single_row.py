"""Regressions for the third review of the SQL single-row write paths."""
import pytest


@pytest.mark.parametrize('backend_name', ['sqlite'])
async def test_sqlite_single_row_write_with_a_rowid_column(db):
    await db.query('CREATE TABLE rc (a INTEGER, b INTEGER, rowid INTEGER, v INTEGER, PRIMARY KEY (a, b))')
    await db.query('INSERT INTO rc VALUES (1, 1, 7, 0), (1, 2, 7, 0)')  # the user rowid column repeats
    assert await db.update_one('rc', {'a': 1, 'b': 1}, {'v': 1}) == 1
    assert await db.count('rc', {'v': 1}) == 1
    assert await db.delete_one('rc', {'a': 1, 'b': 1}) == 1
    assert await db.count('rc') == 1


@pytest.mark.parametrize('backend_name', ['sqlite'])
async def test_sqlite_single_row_write_without_rowid(db):
    await db.query('CREATE TABLE wr (a INTEGER, b TEXT, v INTEGER, PRIMARY KEY (a, b)) WITHOUT ROWID')
    await db.query("INSERT INTO wr VALUES (1, 'x', 0), (1, 'y', 0)")
    assert await db.update_one('wr', {'a': 1}, {'v': 1}) == 1
    assert await db.count('wr', {'v': 1}) == 1
    assert await db.delete_one('wr', {'a': 1}) == 1
    assert await db.count('wr') == 1


@pytest.mark.parametrize('backend_name', ['postgresql'])
async def test_postgres_single_row_write_on_inheriting_tables(db):
    await db.query('CREATE TABLE pa (id INT PRIMARY KEY, v INT)')
    await db.query('CREATE TABLE ch (extra INT) INHERITS (pa)')
    await db.query('INSERT INTO pa VALUES (1, 0)')
    await db.query('INSERT INTO ch VALUES (1, 0, 0)')  # same id, in the child
    assert await db.update_one('pa', {'id': 1}, {'v': 1}) == 1
    assert await db.count('pa', {'v': 1}) == 1
    assert await db.delete_one('pa', {'id': 1}) == 1
    assert await db.count('pa') == 1


@pytest.mark.parametrize('backend_name', ['mysql'])
async def test_mysql_single_row_write_on_temporary_table(db):
    await db.query('CREATE TABLE tt (id INT PRIMARY KEY, v INT)')
    async with db.transaction():  # one connection, so the TEMPORARY table stays visible
        await db.query('CREATE TEMPORARY TABLE tt (id INT, v INT)')  # shadows tt, no key
        await db.query('INSERT INTO tt VALUES (1, 0), (1, 0)')
        assert await db.update_one('tt', {'id': 1}, {'v': 1}) == 1
        assert await db.count('tt', {'v': 1}) == 1
        assert await db.delete_one('tt', {'id': 1}) == 1
        assert await db.count('tt') == 1
        await db.query('DROP TEMPORARY TABLE tt')


@pytest.mark.parametrize('backend_name', ['postgresql'])
async def test_postgres_query_with_data_modifying_cte_returns_count(db):
    await db.query('CREATE TABLE cte (id INT, v INT)')
    await db.query('INSERT INTO cte VALUES (1, 0), (2, 0)')
    sql = 'WITH d AS (DELETE FROM cte WHERE id = 2 RETURNING *) UPDATE cte SET v = 1 WHERE id = 1'
    assert await db.query(sql) == 1
    assert await db.query('SELECT id, v FROM cte') == [{'id': 1, 'v': 1}]
