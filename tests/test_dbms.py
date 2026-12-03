"""DBMS setup/teardown, including use from plain synchronous code."""
import asyncio
import gc
import os
import warnings

import pytest

from odbms import DBMS
from models import Person


def test_unsupported_database():
    with pytest.raises(ValueError, match='Unsupported'):
        DBMS.initialize('oracle')


def test_sync_initialize_and_several_event_loops(settings):
    """initialize() does no I/O, so it works from sync code; each asyncio.run() gets its own pool."""
    DBMS.initialize(**settings)
    assert DBMS.is_connected()
    try:
        Person.drop_table()
        Person.create_table()  # sync helper: runs its own event loop
        saved = asyncio.run(Person(name='sync').save())
        assert asyncio.run(Person.get(saved.id)).name == 'sync'
        assert asyncio.run(Person.count()) == 1
        Person.drop_table()
    finally:
        DBMS.disconnect()
    assert not DBMS.is_connected() and DBMS.Database is None


async def test_initialize_async_connects_and_disconnects(settings):
    await DBMS.initialize_async(**settings)
    assert DBMS.is_connected()
    with pytest.raises(RuntimeError):
        DBMS.disconnect()  # sync disconnect inside a running loop
    await DBMS.disconnect_async()
    assert not DBMS.is_connected()
    await DBMS.disconnect_async()  # no-op when already disconnected


@pytest.mark.parametrize('dbms', ['postgresql', 'mysql', 'mongodb'])
async def test_initialize_async_fails_fast_on_bad_server(dbms):
    options = {'options': {'serverSelectionTimeoutMS': 500}} if dbms == 'mongodb' else {'connect_timeout': 2}
    with pytest.raises(Exception):
        await DBMS.initialize_async(dbms, host='127.0.0.1', port=1, username='u', password='p', database='x',
                                    **options)
    assert DBMS.Database is None and not DBMS.is_connected()
    if dbms == 'mongodb':
        # PyMongo 4.20 leaves the refused socket for the garbage collector even after client.close().
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', ResourceWarning)
            gc.collect()


async def test_failed_first_connection_is_retried(settings):
    """A failed pool creation must not be cached forever."""
    if settings['dbms'] in ('sqlite', 'mongodb'):
        pytest.skip('no pool to cache (MongoDB clients reconnect by themselves)')
    DBMS.initialize(**{**settings, 'port': 1, 'connect_timeout': 2,
                       'options': {'serverSelectionTimeoutMS': 500}})
    db = DBMS.Database
    with pytest.raises(Exception):
        await db.connect()
    db.config['port'] = settings['port']
    await db.connect()
    await DBMS.disconnect_async()


async def test_mongodb_connection_string(settings):
    if settings['dbms'] != 'mongodb':
        pytest.skip('MongoDB only')
    # The URL as given, so query options such as directConnection=true still apply.
    uri = os.environ['ODBMS_TEST_MONGODB_URL']
    await DBMS.initialize_async('mongodb', host=uri, database=settings['database'])
    assert (await DBMS.Database.query({'ping': 1}))['ok'] == 1
    await DBMS.disconnect_async()


async def test_sqlite_creates_parent_directories(tmp_path):
    path = tmp_path / 'nested' / 'dir' / 'app.db'
    await DBMS.initialize_async('sqlite', database=str(path))
    await DBMS.Database.query('CREATE TABLE t (x INTEGER)')
    await DBMS.disconnect_async()
    assert path.exists()


async def test_sqlite_in_memory():
    await DBMS.initialize_async('sqlite', database=':memory:')
    await Person.create_table_async()
    await Person(name='mem').save()
    assert await Person.count() == 1
    await DBMS.disconnect_async()


async def test_pool_survives_a_caller_cancelled_while_it_opens(settings):
    """Cancelling one caller must not close the pool the others share."""
    if settings['dbms'] == 'sqlite':
        pytest.skip('SQLite has no pool')
    await DBMS.initialize_async(**settings)
    db = DBMS.Database
    await db.disconnect()  # start without a pool
    pool = getattr(db, '_pool', None) or db._client
    waiter = asyncio.ensure_future(pool.get())
    other = asyncio.ensure_future(pool.get())
    await asyncio.sleep(0)
    waiter.cancel()
    first = await other
    assert await pool.get() is first
    await DBMS.disconnect_async()


def test_each_thread_gets_its_own_pool(settings):
    """Loops in different threads must not replace each other's pool."""
    import threading
    DBMS.initialize(**settings)
    errors = []

    def work(n):
        try:
            async def run():
                for _ in range(3):
                    await DBMS.Database.count('nothing_here') if DBMS.Database.dbms == 'mongodb' else \
                        await DBMS.Database.query('SELECT 1 AS x')
                    await asyncio.sleep(0.01)
            asyncio.run(run())
        except BaseException as exc:  # noqa: BLE001 - reported below
            errors.append(exc)

    threads = [threading.Thread(target=work, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    DBMS.disconnect()
    assert errors == []


async def test_reinitialize_closes_the_previous_database(tmp_path):
    await DBMS.initialize_async('sqlite', database=str(tmp_path / 'a.db'))
    old = DBMS.Database
    await old.query('CREATE TABLE t (x INTEGER)')
    DBMS.initialize('sqlite', database=str(tmp_path / 'b.db'))
    await asyncio.sleep(0.05)
    assert old._conn is None
    await DBMS.disconnect_async()
