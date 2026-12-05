"""Regression tests for the fourth review's migration, cache and test-helper findings."""
import asyncio
import json

import pytest
from pymongo.uri_parser import parse_uri

from odbms import QueryCache, cached_query
from odbms.migrations import MigrationManager
from test_review_mongo import mongo_uri


async def counter_migration(db, directory) -> None:
    """Migration 001 raises counter.n by one; its reversal lowers it by one."""
    if db.dbms == 'mongodb':
        def step(by):
            return [{'type': 'mongodb_command',
                     'command': {'update': 'counter', 'updates': [{'q': {}, 'u': {'$inc': {'n': by}}}]}}]
    else:
        await db.query('CREATE TABLE counter (n INTEGER)')

        def step(by):
            return [{'type': 'custom_sql', 'sql': f'UPDATE counter SET n = n + ({by})'}]
    await db.insert_one('counter', {'n': 0})
    with open(directory / '001_count.json', 'w') as f:
        json.dump({'version': '001', 'up': {'operations': step(1)}, 'down': {'operations': step(-1)}}, f)


def start_together(manager, callers: int = 2) -> None:
    """Make every caller read the applied versions before any of them goes on to change something."""
    read_applied, waiting, everyone = manager.applied, [], asyncio.Event()

    async def applied():
        versions = await read_applied()
        waiting.append(1)
        if len(waiting) >= callers:
            everyone.set()
        await asyncio.wait_for(everyone.wait(), 10)
        return versions

    manager.applied = applied


async def test_concurrent_rollbacks_reverse_a_migration_once(db, tmp_path):
    manager = MigrationManager(str(tmp_path / 'migrations'))
    await counter_migration(db, tmp_path / 'migrations')
    assert await manager.migrate() == ['001']
    assert (await db.find_one('counter'))['n'] == 1

    start_together(manager)
    results = await asyncio.gather(manager.rollback(), manager.rollback())
    del manager.applied
    # Before the fix both ran 'down' (counter -1) and both reported ['001'].
    assert sorted(results) == [[], ['001']]
    assert (await db.find_one('counter'))['n'] == 0
    assert await manager.applied() == []


async def test_failed_rollback_keeps_the_history_row(db, tmp_path):
    manager = MigrationManager(str(tmp_path / 'migrations'))
    await counter_migration(db, tmp_path / 'migrations')
    # The reversal drops a table (MySQL commits there, MongoDB has no transaction) and then fails.
    down = [{'type': 'drop_table', 'table': 'counter'}, {'type': 'no_such_operation'}]
    with open(tmp_path / 'migrations' / '001_count.json', 'w') as f:
        json.dump({'version': '001', 'up': {'operations': []}, 'down': {'operations': down}}, f)
    assert await manager.migrate() == ['001']

    with pytest.raises(ValueError, match='no_such_operation'):
        await manager.rollback()
    # Claimed first, but the reversal didn't finish: the version must still count as applied.
    assert await manager.applied() == ['001']


def test_reader_called_by_keyword_is_invalidated():
    cache = QueryCache()
    cache.clear()
    rows = ['old']

    @cached_query(ttl=60)
    def read(sql):
        return list(rows)

    try:
        assert read(sql='SELECT name FROM users') == ['old']
        rows[:] = ['new']
        # Before the fix only a positional argument was captured, so this removed nothing.
        assert cache.invalidate('users') == 1
        assert read(sql='SELECT name FROM users') == ['new']
    finally:
        cache.clear()


def test_mongo_uri_keeps_the_auth_database(monkeypatch):
    def swapped(url):
        monkeypatch.setenv('ODBMS_TEST_MONGODB_URL', url)
        parsed = parse_uri(mongo_uri('scratch'))
        assert parsed['database'] == 'scratch'
        parsed['options'] = {key.lower(): value for key, value in parsed['options'].items()}
        # What PyMongo authenticates against: authSource, else the URI's database, else admin.
        return parsed, parsed['options'].get('authsource', parsed['database'] or 'admin')

    # Before the fix an implicit auth database followed the path to 'scratch'.
    parsed, source = swapped('mongodb://user:secret@db.example:27017/accounts?directConnection=true')
    assert source == 'accounts'
    assert (parsed['username'], parsed['password']) == ('user', 'secret')
    assert parsed['options']['directconnection'] is True
    assert swapped('mongodb://user:secret@db.example:27017')[1] == 'admin'
    assert swapped('mongodb://user:secret@db.example:27017/accounts?authSource=people')[1] == 'people'
    # No credentials, nothing to authenticate: the URI only has its database swapped.
    monkeypatch.setenv('ODBMS_TEST_MONGODB_URL', 'mongodb://db.example:27017/accounts')
    assert mongo_uri('scratch') == 'mongodb://db.example:27017/scratch'
