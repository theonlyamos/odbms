"""Shared fixtures.

SQLite always runs. The server databases run when their URL is set, otherwise their tests skip:

    ODBMS_TEST_POSTGRESQL_URL=postgresql://user:pass@localhost:5432/odbms_test
    ODBMS_TEST_MYSQL_URL=mysql://user:pass@localhost:3306/odbms_test
    ODBMS_TEST_MONGODB_URL=mongodb://localhost:27017/odbms_test

Set ODBMS_TEST_REQUIRE_ALL=1 to fail instead of skip when a server database isn't configured.
docker-compose.test.yml starts all three with matching credentials.
"""
import os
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
    return settings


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
    """A connected, empty database for one test."""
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
