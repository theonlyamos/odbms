"""Text ids (__id_type__ = str) and the SQLite connection options."""
import sqlite3
import threading
import uuid
from typing import List

import pytest

from odbms import DBMS, LegacySchemaError, ManyToMany, ManyToOne, Model
from odbms.orms.sqlitedb import SQLiteDB


class Note(Model):
    __id_type__ = str
    title: str
    tags: List[str] = []


class Folder(Model):
    __id_type__ = str
    name: str


class Page(Model):
    __id_type__ = str
    title: str
    folder = ManyToOne('Folder')
    notes = ManyToMany('Note')


class Counter(Model):  # numbered rows next to text ones
    name: str
    folder = ManyToOne('Folder')


async def _tables(*models):
    for model in models:
        await model.create_table_async()


def _is_uuid(value) -> bool:
    return isinstance(value, str) and str(uuid.UUID(value)) == value


async def test_save_makes_a_uuid_and_updates_in_place(db):
    await _tables(Note)
    note = await Note(title='a', tags=['x']).save()
    assert _is_uuid(note.id)
    first = note.id
    note.title = 'b'
    await note.save()
    assert note.id == first
    assert await Note.count() == 1
    loaded = await Note.get(first)
    assert (loaded.id, loaded.title, loaded.tags) == (first, 'b', ['x'])


async def test_an_id_you_choose_is_kept(db):
    await _tables(Note)
    note = await Note(id='device-a:1', title='mine').save()
    assert note.id == 'device-a:1'
    assert (await Note.get('device-a:1')).title == 'mine'
    await Note.update_one({'id': 'device-a:1'}, {'title': 'renamed'})
    assert (await Note.find_one({'id': 'device-a:1'})).title == 'renamed'
    assert await note.delete() == 1
    assert await Note.get('device-a:1') is None


async def test_digit_ids_stay_text(db):
    """A text id made of digits isn't turned into a number on the way to the database."""
    await _tables(Note)
    await Note(id='0042', title='zeros').save()
    await Note(id='42', title='plain').save()
    assert (await Note.get('0042')).title == 'zeros'
    assert (await Note.get('42')).title == 'plain'
    assert (await Note.get(42)).title == 'plain'  # a number is looked up as its text
    assert {n.id for n in await Note.find({'id': {'$in': ['0042', '42']}})} == {'0042', '42'}


async def test_insert_and_insert_many_make_ids(db):
    await _tables(Note)
    new_id = await Note.insert({'title': 'raw'})
    assert _is_uuid(new_id)
    assert (await Note.get(new_id)).title == 'raw'
    made = await Note.insert_many([{'title': 'one'}, Note(title='two'), {'id': 'kept', 'title': 'three'}])
    assert _is_uuid(made[0].id) and _is_uuid(made[1].id) and made[2].id == 'kept'
    assert len({n.id for n in made}) == 3
    assert await Note.count() == 4


async def test_upsert_gives_the_new_record_an_id(db):
    await _tables(Note)
    assert await Note.update_one({'title': 'made'}, {'tags': ['u']}, upsert=True) == 0
    made = await Note.find_one({'title': 'made'})
    assert _is_uuid(made.id) and made.tags == ['u']
    assert await Note.update_one({'title': 'made'}, {'tags': ['v']}, upsert=True) == 1
    assert await Note.count() == 1
    assert (await Note.get(made.id)).tags == ['v']
    await Note.update_one({'id': 'chosen'}, {'title': 'by id'}, upsert=True)
    assert (await Note.get('chosen')).title == 'by id'


async def test_a_failed_first_save_can_be_retried(db):
    await _tables(Note)
    await Note(id='taken', title='first').save()
    clash = Note(title='second')
    clash.__class__._new_id = staticmethod(lambda: 'taken')
    try:
        with pytest.raises(Exception):
            await clash.save()
        assert clash.id is None
    finally:
        del Note._new_id
    await clash.save()
    assert _is_uuid(clash.id)
    assert await Note.count() == 2


async def test_relationships_between_text_id_models(db):
    await _tables(Folder, Note, Page, Counter)
    folder = await Folder(name='inbox').save()
    notes = [await Note(title='n1').save(), await Note(title='n2').save()]
    page = await Page(title='p', folder=folder, notes=notes).save()
    loaded = await Page.get(page.id)
    assert (await loaded.fetch_related('folder')).id == folder.id
    assert [n.id for n in await loaded.fetch_related('notes')] == [n.id for n in notes]
    eager = await Page.find_many(eager_load=['folder', 'notes'])
    assert eager[0].folder.name == 'inbox' and len(eager[0].notes) == 2
    # A numbered model can point at a text one.
    counter = await Counter(name='c', folder=folder).save()
    assert isinstance(counter.id, int) or db.dbms == 'mongodb'
    assert (await (await Counter.get(counter.id)).fetch_related('folder')).name == 'inbox'


async def test_text_id_column_types(db):
    if db.dbms == 'mongodb':
        pytest.skip('no columns')
    await _tables(Folder, Page, Counter)
    assert Page._column_definitions(db.dbms)[db.q('id')] == {
        'sqlite': 'TEXT PRIMARY KEY', 'postgresql': 'TEXT PRIMARY KEY', 'mysql': 'VARCHAR(64) PRIMARY KEY'}[db.dbms]
    text = {'sqlite': 'TEXT', 'postgresql': 'TEXT', 'mysql': 'VARCHAR(64)'}[db.dbms]
    assert Page._relation_columns(db.dbms)['folder_id'] == text
    assert Counter._relation_columns(db.dbms)['folder_id'] == text
    assert 'PRIMARY KEY' in Counter._column_definitions(db.dbms)[db.q('id')]
    assert Counter._column_definitions(db.dbms)[db.q('id')] != Page._column_definitions(db.dbms)[db.q('id')]


async def test_legacy_schema_error_is_a_runtime_error(tmp_path):
    await DBMS.initialize_async('sqlite', database=str(tmp_path / 'old.db'))
    try:
        await DBMS.Database.query('CREATE TABLE notes (title TEXT, tags TEXT, created_at TEXT, updated_at TEXT, '
                                  'id TEXT PRIMARY KEY)')
        with pytest.raises(LegacySchemaError) as caught:
            await Note.create_table_async()
        assert isinstance(caught.value, RuntimeError)
    finally:
        await DBMS.disconnect_async()


async def test_sqlite_busy_timeout_and_journal_mode(tmp_path):
    path = str(tmp_path / 'opts.db')
    await DBMS.initialize_async('sqlite', database=path, busy_timeout=15000, journal_mode='wal')
    try:
        db = DBMS.Database
        assert (await db.query('PRAGMA busy_timeout'))[0]['timeout'] == 15000
        assert (await db.query('PRAGMA journal_mode'))[0]['journal_mode'] == 'wal'
        # Another connection holds the write lock briefly: with the timeout, the write waits instead of failing.
        await db.query('CREATE TABLE t (n INTEGER)')
        other = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        release = threading.Timer(0.3, lambda: other.execute('COMMIT'))
        try:
            other.execute('BEGIN IMMEDIATE')
            other.execute('INSERT INTO t VALUES (1)')
            release.start()
            assert await db.query('INSERT INTO t VALUES (2)') == 1
        finally:
            release.join()
            other.close()
        assert [r['n'] for r in await db.query('SELECT n FROM t ORDER BY n')] == [1, 2]
    finally:
        await DBMS.disconnect_async()


def test_sqlite_defaults_are_unchanged(tmp_path):
    db = SQLiteDB(database=str(tmp_path / 'plain.db'))
    try:
        conn = db._open()
        assert conn.execute('PRAGMA busy_timeout').fetchone()[0] == 5000
        assert conn.execute('PRAGMA journal_mode').fetchone()[0] == 'delete'
    finally:
        conn.close()
        db._executor.shutdown()


@pytest.mark.parametrize('options', [{'busy_timeout': -1}, {'busy_timeout': '5s'}, {'busy_timeout': True},
                                     {'journal_mode': 'wal; DROP TABLE t'}, {'journal_mode': 'fast'}])
def test_sqlite_refuses_bad_options(options):
    with pytest.raises(ValueError):
        SQLiteDB(database=':memory:', **options)


async def test_upsert_takes_its_id_from_an_equality_anywhere_in_the_filter(db):
    await _tables(Note)
    nested = {'$and': [{'id': 'nested'}, {'title': 'n'}]}
    assert await Note.update_one(nested, {'tags': ['a']}, upsert=True) == 0
    assert await Note.update_one(nested, {'tags': ['b']}, upsert=True) == 1  # the same record, not a second
    assert await Note.count() == 1
    assert (await Note.get('nested')).tags == ['b']
    await Note.update_one({'id': {'$eq': 'equal'}}, {'title': 'e'}, upsert=True)
    assert (await Note.get('equal')).title == 'e'


async def test_upsert_makes_an_id_when_the_filter_only_narrows_ids(db):
    await _tables(Note)
    await Note.update_one({'id': {'$ne': 'other'}, 'title': 'made'}, {'tags': ['u']}, upsert=True)
    made = await Note.find_one({'title': 'made'})
    assert _is_uuid(made.id)


async def test_ids_that_look_like_object_ids_stay_text(db):
    await _tables(Note)
    lower, upper = 'abcdefabcdefabcdefabcdef', 'ABCDEFABCDEFABCDEFABCDEF'
    if db.dbms == 'mysql':  # its text compares without case, so these two would be one id there
        upper = '0123456789abcdef01234567'
    await Note(id=lower, title='lower').save()
    await Note(id=upper, title='upper').save()
    assert await Note.count() == 2
    assert (await Note.get(lower)).title == 'lower'
    assert (await Note.get(upper)).title == 'upper'
    assert [n.title for n in await Note.find_many({'id': {'$in': [upper]}})] == ['upper']
    note = await Note.get(lower)
    note.title = 'changed'
    await note.save()
    assert (await Note.get(lower)).title == 'changed' and (await Note.get(upper)).title == 'upper'
    assert await Note.delete_many({'id': lower}) == 1
    assert [n.id for n in await Note.find_many()] == [upper]


async def test_a_numbered_model_tells_text_ids_apart(db):
    await _tables(Folder, Counter)
    padded = await Folder(id='0042', name='padded').save()
    plain = await Folder(id='42', name='plain').save()
    await Counter(name='a', folder=padded).save()
    await Counter(name='b', folder=plain).save()
    loaded = await Counter.find_many(sort='name', eager_load=['folder'])
    assert [c.folder.name for c in loaded] == ['padded', 'plain']


async def test_a_list_field_is_matched_by_its_value(db):
    await _tables(Note)
    await Note(id='empty', title='e').save()
    await Note(id='tagged', title='t', tags=['a', 'b']).save()
    assert [n.id for n in await Note.find_many({'tags': []})] == ['empty']
    assert [n.id for n in await Note.find_many({'tags': ['a', 'b']})] == ['tagged']
    assert [n.id for n in await Note.find_many({'tags': {'$ne': []}})] == ['tagged']
    assert await Note.update_one({'id': 'empty', 'tags': []}, {'tags': ['c']}) == 1
    assert await Note.update_one({'id': 'empty', 'tags': []}, {'tags': ['d']}) == 0
    assert (await Note.get('empty')).tags == ['c']
