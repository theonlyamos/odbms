"""Regression tests for review findings in cache.py and migrations.py."""
import json

import pytest

from odbms import QueryCache, cached_query
from odbms.migrations import MIGRATIONS_TABLE, MigrationManager


@pytest.fixture
def fresh_cache():
    cache = QueryCache()
    cache.clear()
    yield cache
    cache.clear()


def test_readers_from_one_factory_do_not_share_entries(fresh_cache):
    def make_reader(records):
        @cached_query()
        def read(table):
            return records[table]
        return read

    first = make_reader({'users': ['alice']})
    second = make_reader({'users': ['bob']})
    assert first.__qualname__ == second.__qualname__
    assert first('users') == ['alice']
    assert second('users') == ['bob']


async def test_read_racing_an_invalidation_is_not_cached(fresh_cache):
    rows = ['old']

    @cached_query()
    async def read(table):
        result = list(rows)
        rows[0] = 'new'  # a write lands while the read is in flight...
        fresh_cache.invalidate('users')  # ...and invalidates before the read stores its result
        return result

    assert await read('users') == ['old']
    assert await read('users') == ['new']  # the stale 'old' wasn't cached


def test_key_keeps_dict_order(fresh_cache):
    fresh_cache.set('SELECT * FROM users', [{'a': 1, 'b': -1}], 'a-then-b')
    assert fresh_cache.get('SELECT * FROM users', [{'b': -1, 'a': 1}]) is None


@pytest.fixture
def manager(tmp_path):
    return MigrationManager(str(tmp_path / 'migrations'))


def write_raw(manager, version, body):
    with open(f'{manager.migrations_dir}/{version}_m.json', 'w') as f:
        json.dump({'version': version, 'description': 'm', **body}, f)


@pytest.mark.parametrize('up', [None, {}, {'operation': []}, {'operations': 'x'}])
async def test_migration_without_operations_list_is_refused(db, manager, up):
    ok_up = [{'type': 'custom_sql', 'sql': 'SELECT 1'}] if db.dbms != 'mongodb' else []
    write_raw(manager, '1', {'up': {'operations': ok_up}, 'down': {'operations': []}})
    body = {'down': {'operations': []}}
    if up is not None:
        body['up'] = up
    write_raw(manager, '2', body)
    with pytest.raises(ValueError, match='Migration 2'):
        await manager.migrate()
    assert await manager.applied() == []  # checked before anything ran, '1' included


async def test_empty_operations_list_is_fine(db, manager):
    write_raw(manager, '1', {'up': {'operations': []}, 'down': {'operations': []}})
    assert await manager.migrate() == ['1']
    assert await manager.rollback() == ['1']


async def test_rollback_without_down_operations_is_refused(db, manager):
    write_raw(manager, '1', {'up': {'operations': []}, 'down': {'operatoins': []}})
    assert await manager.migrate() == ['1']
    with pytest.raises(ValueError, match='Migration 1'):
        await manager.rollback()
    assert await manager.applied() == ['1']
    assert MIGRATIONS_TABLE in await db.tables()
