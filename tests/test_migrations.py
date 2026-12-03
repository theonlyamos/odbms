"""JSON migrations, run against every backend."""
import json
import os

import pytest

from odbms.migrations import MigrationManager


def write(path, up, down):
    with open(path) as f:
        data = json.load(f)
    data['up']['operations'], data['down']['operations'] = up, down
    with open(path, 'w') as f:
        json.dump(data, f)
    return data['version']


@pytest.fixture
def manager(tmp_path):
    return MigrationManager(str(tmp_path / 'migrations'))


def create_widgets(db):
    if db.dbms == 'mongodb':
        return [{'type': 'mongodb_command', 'command': {'create': 'widgets'}}]
    return [{'type': 'create_table', 'table': 'widgets',
             'columns': [{'name': 'id', 'type': 'INTEGER PRIMARY KEY'}, {'name': 'name', 'type': 'VARCHAR(50)'}]}]


async def test_create_migration_file(manager):
    path = manager.create_migration('Add Users table!')
    assert path.endswith('_add_users_table.json')
    with open(path) as f:
        data = json.load(f)
    assert data['description'] == 'Add Users table!' and data['up'] == {'operations': []}


async def test_migrate_rollback_cycle(db, manager):
    v1 = write(manager.create_migration('widgets'), create_widgets(db), [{'type': 'drop_table', 'table': 'widgets'}])
    v2_up = [{'type': 'create_index', 'table': 'widgets', 'columns': ['name'], 'unique': True}]
    v2_down = []
    if db.dbms != 'mongodb':
        v2_up.insert(0, {'type': 'add_column', 'table': 'widgets', 'column': 'size', 'column_type': 'INTEGER'})
        v2_up.append({'type': 'custom_sql', 'sql': "INSERT INTO widgets (id, name, size) VALUES (1, 'w', 3)"})
        v2_down = [{'type': 'custom_sql', 'sql': 'DELETE FROM widgets'},
                   {'type': 'drop_column', 'table': 'widgets', 'column': 'size'}]
    v2 = write(manager.create_migration('widget size'), v2_up, v2_down)

    assert await manager.migrate() == [v1, v2]
    assert await manager.applied() == [v1, v2]
    assert await db.table_exists('widgets')
    if db.dbms != 'mongodb':
        assert 'size' in await db.columns('widgets')
        assert (await db.find_one('widgets'))['size'] == 3
    assert await manager.migrate() == []  # nothing pending

    assert await manager.rollback() == [v2]
    if db.dbms != 'mongodb':
        assert 'size' not in await db.columns('widgets')
    assert await manager.rollback(5) == [v1]
    assert not await db.table_exists('widgets')
    assert await manager.applied() == []

    assert await manager.migrate(target_version=v1) == [v1]
    assert await manager.applied() == [v1]
    assert await manager.migrate(target_version=v1) == []  # already at v1: nothing newer to undo
    assert await manager.migrate() == [v2]
    assert await manager.migrate(target_version=v1) == [v2]  # roll back to v1
    assert await manager.applied() == [v1]


async def test_failed_migration_is_not_recorded(db, manager):
    if db.dbms == 'mongodb':
        pytest.skip('no SQL')
    write(manager.create_migration('broken'),
          create_widgets(db) + [{'type': 'custom_sql', 'sql': 'THIS IS NOT SQL'}], [])
    with pytest.raises(Exception):
        await manager.migrate()
    assert await manager.applied() == []
    if db.dbms != 'mysql':  # MySQL commits DDL implicitly; the others roll it back
        assert not await db.table_exists('widgets')


async def test_rollback_with_missing_file_keeps_history(db, manager):
    path = manager.create_migration('widgets')
    v1 = write(path, create_widgets(db), [{'type': 'drop_table', 'table': 'widgets'}])
    await manager.migrate()
    os.remove(path)
    with pytest.raises(FileNotFoundError, match=v1):
        await manager.rollback()
    assert await manager.applied() == [v1]
    assert await db.table_exists('widgets')


async def test_unknown_operation(db, manager):
    write(manager.create_migration('odd'), [{'type': 'teleport'}], [])
    with pytest.raises(ValueError, match='Unknown migration operation'):
        await manager.migrate()
