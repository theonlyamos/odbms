"""Regression tests for the third review's CLI, migration and cache findings."""
import json

import pytest

from odbms import DBMS, QueryCache, cached_query, cli
from odbms.migrations import MigrationManager


def test_cli_mongodb_uri_database_is_not_overridden(monkeypatch):
    opened = {}

    async def fake_initialize(dbms, **kwargs):
        DBMS.initialize(dbms, **kwargs)  # lazy: no server needed to resolve the database name
        opened['name'] = (await DBMS.Database._db()).name

    monkeypatch.setattr(DBMS, 'initialize_async', fake_initialize)
    monkeypatch.setattr(cli.code, 'interact', lambda **kwargs: None)
    cli.main(['mongodb', '--host', 'mongodb://127.0.0.1:1/otherdb'])
    # Before the fix --database defaulted to 'runit' and beat the URI's database.
    assert opened['name'] == 'otherdb'
    assert cli.build_parser().parse_args(['mongodb', '--database', 'x']).database == 'x'


def write_migration(directory, filename, version, up, down):
    with open(directory / filename, 'w') as f:
        json.dump({'version': version, 'up': {'operations': up}, 'down': {'operations': down}}, f)


async def test_duplicate_migration_versions_are_refused_before_any_change(tmp_path):
    directory = tmp_path / 'migrations'
    manager = MigrationManager(str(directory))
    await DBMS.initialize_async('sqlite', database=str(tmp_path / 'dup.db'))
    try:
        db = DBMS.Database
        write_migration(directory, 'a_keep.json', '1',
                        [{'type': 'create_table', 'table': 'keep', 'columns': [{'name': 'id', 'type': 'INTEGER'}]}],
                        [{'type': 'drop_table', 'table': 'keep'}])
        assert await manager.migrate() == ['1']
        # A second file reusing version 1: before the fix it replaced a_keep in the version dict, so a
        # rollback ran its down() (dropping 'keep') and erased the ledger row.
        write_migration(directory, 'b_other.json', '1', [], [{'type': 'drop_table', 'table': 'keep'}])
        for action in (manager.rollback(), manager.migrate('0'), manager.migrate()):
            with pytest.raises(ValueError, match='a_keep.json.*b_other.json'):
                await action
        assert 'keep' in await db.tables()
        assert await manager.applied() == ['1']
    finally:
        await DBMS.disconnect_async()


def test_raw_sql_read_spanning_invalidate_is_not_cached():
    cache = QueryCache()
    cache.clear()
    rows = ['old']

    @cached_query(ttl=60)
    def read(sql):
        result = list(rows)
        rows[:] = ['new']  # a write lands while the read is in flight...
        cache.invalidate('users')  # ...and invalidates the table the SQL reads
        return result

    try:
        assert read('SELECT name FROM users') == ['old']
        # Before the fix the stale ['old'] was stored (the guard tracked the whole SQL string, not 'users').
        assert read('SELECT name FROM users') == ['new']
    finally:
        cache.clear()
