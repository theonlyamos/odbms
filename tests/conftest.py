"""Shared fixtures.

SQLite always runs. The server databases run when their URL is set, otherwise their tests skip:

    ODBMS_TEST_POSTGRESQL_URL=postgresql://user:pass@localhost:5432/odbms_test
    ODBMS_TEST_MYSQL_URL=mysql://user:pass@localhost:3306/odbms_test
    ODBMS_TEST_MONGODB_URL=mongodb://localhost:27017/odbms_test

Set ODBMS_TEST_REQUIRE_ALL=1 to fail instead of skip when a server database isn't configured.
docker-compose.test.yml starts all three with matching credentials.

Tests never touch the database named in the URL: each run creates '<database>_<run id>' next to it,
empties it between tests and drops it at the end, so the URL's user needs CREATE/DROP DATABASE rights.
"""
import asyncio
import os
import uuid
from urllib.parse import parse_qsl, unquote, urlsplit

import pytest

from odbms import DBMS

BACKENDS = ['sqlite', 'postgresql', 'mysql', 'mongodb']


def backend_settings(name: str, tmp_path) -> dict:
    if name == 'sqlite':
        return {'dbms': 'sqlite', 'database': str(tmp_path / 'test.db')}
    url = os.environ.get(f'ODBMS_TEST_{name.upper()}_URL')
    if not url:
        if os.environ.get('ODBMS_TEST_REQUIRE_ALL'):
            pytest.fail(f'ODBMS_TEST_{name.upper()}_URL is not set')
        pytest.skip(f'set ODBMS_TEST_{name.upper()}_URL to run {name} tests')
    parts = urlsplit(url)
    settings = {'dbms': name, 'host': parts.hostname or 'localhost', 'port': parts.port,
                'username': unquote(parts.username) if parts.username else None,
                'password': unquote(parts.password) if parts.password else None,
                'database': parts.path.lstrip('/')}
    query = {k: {'true': True, 'false': False}.get(v.lower(), v) for k, v in parse_qsl(parts.query)}
    if query and name == 'mongodb':
        settings['options'] = query
    return _private_database(settings)


# backend -> (settings for the URL's database, settings for this run's private database)
_PRIVATE: dict = {}
_RUN_ID = uuid.uuid4().hex


async def _admin(settings: dict, command) -> None:
    await DBMS.initialize_async(**settings)
    try:
        await DBMS.Database.query(command)
    finally:
        await DBMS.disconnect_async()


async def _tables(settings: dict) -> list:
    await DBMS.initialize_async(**settings)
    try:
        return await DBMS.Database.tables()
    finally:
        await DBMS.disconnect_async()


def _private_database(settings: dict) -> dict:
    """Swap the URL's database for a private one made for this test run.

    Tests only ever see '<database>_<run id>', so cleanup between tests can empty it without touching
    anything else on the server; drop_private_databases() removes it when the run ends.
    The URL's user needs rights to create and drop databases.
    """
    name = settings['dbms']
    if name not in _PRIVATE:
        private = {**settings, 'database': f"{settings['database']}_{_RUN_ID}"}
        if name == 'postgresql':
            asyncio.run(_admin(settings, f'CREATE DATABASE "{private["database"]}"'))
        elif name == 'mysql':
            asyncio.run(_admin(settings, f'CREATE DATABASE `{private["database"]}`'))
        elif asyncio.run(_tables(private)):  # MongoDB creates it on first write; never adopt one with data
            pytest.fail(f"MongoDB database {private['database']} already exists; refusing to use it")
        _PRIVATE[name] = (settings, private)
    return dict(_PRIVATE[name][1])


@pytest.fixture(scope='session', autouse=True)
def drop_private_databases():
    yield
    for name, (url_settings, private) in _PRIVATE.items():
        if name == 'postgresql':
            command = f'DROP DATABASE IF EXISTS "{private["database"]}" WITH (FORCE)'
            asyncio.run(_admin(url_settings, command))
        elif name == 'mysql':
            asyncio.run(_admin(url_settings, f'DROP DATABASE IF EXISTS `{private["database"]}`'))
        else:
            asyncio.run(_admin(private, {'dropDatabase': 1}))


@pytest.fixture(params=BACKENDS)
def backend_name(request):
    return request.param


@pytest.fixture
def settings(backend_name, tmp_path):
    return backend_settings(backend_name, tmp_path)


async def _drop_everything(db):
    for table in await db.tables():
        await db.drop_table(table)


@pytest.fixture
async def db(settings):
    """A connected, empty database for one test (the run's private database, see _private_database)."""
    await DBMS.initialize_async(**settings)
    database = DBMS.Database
    await _drop_everything(database)
    yield database
    await _drop_everything(database)
    await DBMS.disconnect_async()


@pytest.fixture
async def mongo_supports_transactions(db):
    if db.dbms == 'mongodb':
        hello = await db.query({'hello': 1})
        if 'setName' not in hello:
            pytest.skip('MongoDB transactions need a replica set')
