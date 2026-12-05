"""Regression tests for the second review's MongoDB and DBMS findings.

Uses its own database names (odbms_test_mongo*) so it doesn't clash with tests sharing the server.
"""
import asyncio
import os
from urllib.parse import parse_qsl, quote, unquote, urlsplit, urlunsplit

import pytest
from pymongo.errors import DuplicateKeyError, OperationFailure

from conftest import backend_settings
from models import Account, Article
from odbms import DBMS, Model
from odbms.fields import OneToOne

DB_NAME = 'odbms_test_mongo'


def mongo_uri(database: str = '') -> str:
    """The configured URI (credentials, their auth database, options such as directConnection kept) with its database swapped."""
    url = os.environ.get('ODBMS_TEST_MONGODB_URL')
    if not url:
        if os.environ.get('ODBMS_TEST_REQUIRE_ALL'):
            pytest.fail('ODBMS_TEST_MONGODB_URL is not set')
        pytest.skip('set ODBMS_TEST_MONGODB_URL to run mongodb tests')
    parts = urlsplit(url)
    query = parts.query
    if parts.username and 'authsource' not in {key.lower() for key, _ in parse_qsl(query, keep_blank_values=True)}:
        # Credentials without authSource authenticate against the URI's database ('admin' if it has none).
        # Swapping the path would move that to the test database, so name the original explicitly.
        source = quote(unquote(parts.path.lstrip('/')), safe='') or 'admin'
        query = '&'.join(filter(None, [query, f'authSource={source}']))
    return urlunsplit(parts._replace(path=f'/{database}', query=query))


@pytest.fixture
def mongo_settings(tmp_path):
    # Sync: making the run's private database calls asyncio.run(), which can't run inside a loop.
    return backend_settings('mongodb', tmp_path)


@pytest.fixture
async def mongo(mongo_settings):
    # The run's private database (see conftest), so emptying it can't touch anyone else's data.
    await DBMS.initialize_async(**mongo_settings)
    db = DBMS.Database
    for table in await db.tables():
        await db.drop_table(table)
    yield db
    for table in await db.tables():
        await db.drop_table(table)
    await DBMS.disconnect_async()


async def test_uri_database_used_when_no_database_given():
    await DBMS.initialize_async('mongodb', host=mongo_uri(f'{DB_NAME}_uri'))
    try:
        assert (await DBMS.Database._db()).name == f'{DB_NAME}_uri'
    finally:
        await DBMS.disconnect_async()


async def test_explicit_database_beats_uri_and_default_stays_runit():
    await DBMS.initialize_async('mongodb', host=mongo_uri(f'{DB_NAME}_uri'), database=DB_NAME)
    try:
        assert (await DBMS.Database._db()).name == DB_NAME
    finally:
        await DBMS.disconnect_async()
    DBMS.initialize('mongodb', host=mongo_uri())
    try:
        assert (await DBMS.Database._db()).name == 'runit'
    finally:
        await DBMS.disconnect_async()


async def test_drop_table_inside_transaction_is_rolled_back(mongo):
    hello = await mongo.query({'hello': 1})
    if 'setName' not in hello:
        pytest.skip('MongoDB transactions need a replica set')
    await mongo.insert_one('keep_me', {'name': 'a'})
    # MongoDB refuses 'drop' inside a transaction; before the fix it ran outside it and survived rollback.
    with pytest.raises(OperationFailure) as err:
        async with mongo.transaction():
            await mongo.drop_table('keep_me')
    assert err.value.code == 263  # OperationNotSupportedInTransaction
    assert await mongo.count('keep_me') == 1


async def test_one_to_one_unique_index_allows_unset_ids_only(mongo):
    await Article.create_table_async()
    table = Article.table_name()
    await mongo.insert_one(table, {'title': 'a', 'editor_id': None})
    await mongo.insert_one(table, {'title': 'b', 'editor_id': None})
    await mongo.insert_one(table, {'title': 'c'})
    await mongo.insert_one(table, {'title': 'd', 'editor_id': 'e1'})
    with pytest.raises(DuplicateKeyError):  # assigned ids stay unique
        await mongo.insert_one(table, {'title': 'e', 'editor_id': 'e1'})


async def test_other_unique_fields_keep_full_index(mongo):
    await Account.create_table_async()
    table = Account.table_name()
    info = await (await mongo._coll(table)).index_information()
    assert 'partialFilterExpression' not in info[f'uq_{table}_username']
    await mongo.insert_one(table, {'username': None})
    with pytest.raises(DuplicateKeyError):  # unchanged: a plain unique field still allows only one null
        await mongo.insert_one(table, {'username': None})


class RmLooseLink(Model):
    title: str = ''
    editor = OneToOne('models.Author', unique=False, index=True)


async def test_non_unique_one_to_one_index_keeps_plain_options(mongo):
    await RmLooseLink.create_table_async()
    table = RmLooseLink.table_name()
    info = (await (await mongo._coll(table)).index_information())[f'ix_{table}_editor_id']
    assert 'partialFilterExpression' not in info and not info.get('unique')


async def test_failed_initialization_keeps_newer_database(tmp_path):
    # An unreachable server: connect() fails after the server selection timeout.
    failing = asyncio.ensure_future(DBMS.initialize_async(
        'mongodb', host='127.0.0.1', port=1, database=DB_NAME, options={'serverSelectionTimeoutMS': 500}))
    await asyncio.sleep(0.05)
    await DBMS.initialize_async('sqlite', database=str(tmp_path / 'newer.db'))
    newer = DBMS.Database
    try:
        with pytest.raises(Exception):
            await failing
        assert DBMS.Database is newer
        assert DBMS.is_connected()
        await newer.query('SELECT 1')  # still open and usable
    finally:
        await DBMS.disconnect_async()
