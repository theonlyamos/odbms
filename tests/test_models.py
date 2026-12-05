"""The Model API, run against every backend."""
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import List, Optional

import pytest
from bson import ObjectId

from odbms import DBMS, Model
from models import Account, Address, Color, Hooked, Person, Plain, Priority, UserProfile


def close(a: datetime, b: datetime) -> bool:
    """MongoDB stores milliseconds; compare to that precision."""
    return abs(a - b) < timedelta(milliseconds=2)


@pytest.fixture
async def people(db):
    await Person.create_table_async()
    return [await Person(name=n, age=a, score=s, tags=t).save() for n, a, s, t in [
        ('ann', 31, 1.5, ['a']), ('bob', 25, 2.0, ['b', 'c']), ('cy', 40, 3.5, []), ('di', None, 0.0, ['a'])]]


def test_table_name():
    assert Person.table_name() == 'people'
    assert UserProfile.table_name() == 'user_profiles'
    assert Plain.table_name() == 'custom_plain'


async def test_create_table_is_idempotent(db):
    await Person.create_table_async()
    await Person.create_table_async()
    assert await db.table_exists('people') or db.dbms == 'mongodb'


async def test_create_table_refuses_v05_table_name(db):
    if db.dbms == 'mongodb':
        await db.insert_one('userprofiles', {'bio': 'x'})
    else:
        await db.query('CREATE TABLE userprofiles (bio TEXT)')
    with pytest.raises(RuntimeError, match='Upgrading from 0.5'):
        await UserProfile.create_table_async()
    assert not await db.table_exists('user_profiles')


async def test_create_table_refuses_v05_id_column(db):
    if db.dbms == 'mongodb':
        pytest.skip('collections have no columns')
    id_type = 'VARCHAR(255)' if db.dbms == 'mysql' else 'TEXT'
    await db.query(f'CREATE TABLE people (name TEXT, created_at TEXT, updated_at TEXT, id {id_type} PRIMARY KEY)')
    with pytest.raises(RuntimeError, match='Upgrading from 0.5'):
        await Person.create_table_async()


async def test_v05_upgrade_recipe_from_readme(db):
    """The README's 'Upgrading from 0.5' copy recipe, on a table in 0.5.2's layout (every field TEXT)."""
    if db.dbms == 'mongodb':
        pytest.skip('collections have no columns')
    id_type = 'VARCHAR(255)' if db.dbms == 'mysql' else 'TEXT'
    await db.query(f'CREATE TABLE people (name TEXT, tags TEXT, last_seen TEXT, created_at TIMESTAMP, '
                   f'updated_at TIMESTAMP, id {id_type} PRIMARY KEY)')
    await db.insert_one('people', {'id': '7', 'name': 'ama', 'tags': 'a::b', 'last_seen': '2025-01-02T03:04:05',
                                   'created_at': datetime(2024, 5, 6, 7, 8, 9)})

    table = Person.table_name()
    await db.query(f'ALTER TABLE {table} RENAME TO {table}_v05')
    await Person.create_table_async()
    async with db.transaction():
        for row in await db.find(f'{table}_v05'):
            row['id'] = int(row['id'])
            await Person(**Person.normalise(row)).save()
    await db.query(f'DROP TABLE {table}_v05')

    ama = await Person.get(7)
    assert (ama.tags, ama.last_seen, ama.created_at) == (['a', 'b'], datetime(2025, 1, 2, 3, 4, 5),
                                                          datetime(2024, 5, 6, 7, 8, 9))
    assert (await Person(name='new').save()).id == 8


async def test_create_table_adds_new_columns(db):
    if db.dbms == 'mongodb':
        pytest.skip('collections have no columns')

    class Gadget(Model):
        name: str

    await Gadget.create_table_async()

    class Gadget(Model):  # noqa: F811 - a later version of the same model
        name: str
        weight: Optional[float] = None

    await Gadget.create_table_async()
    assert 'weight' in await db.columns('gadgets')
    saved = await Gadget(name='g', weight=1.25).save()
    assert (await Gadget.get(saved.id)).weight == 1.25


async def test_save_insert_and_round_trip_every_type(db):
    await Person.create_table_async()
    when = datetime(2024, 5, 6, 7, 8, 9, 123000)
    p = Person(name='ann', email='a@x.io', age=31, score=1.25, active=False, tags=['x', 'y'],
               meta={'k': [1, 2], 'n': {'deep': True}}, address=Address(city='Accra', zip='00233'),
               color=Color.GREEN, priority=Priority.HIGH, birthday=date(1990, 1, 2), last_seen=when,
               balance=Decimal('10.50'))
    await p.save()
    assert p.id is not None
    assert isinstance(p.id, str if db.dbms == 'mongodb' else int)

    got = await Person.get(p.id)
    assert got.name == 'ann' and got.email == 'a@x.io' and got.age == 31
    assert got.score == 1.25 and got.active is False
    assert got.tags == ['x', 'y']
    assert got.meta == {'k': [1, 2], 'n': {'deep': True}}
    assert got.address == Address(city='Accra', zip='00233')
    assert got.color is Color.GREEN and got.priority is Priority.HIGH
    assert got.birthday == date(1990, 1, 2)
    assert close(got.last_seen, when)
    assert got.balance == Decimal('10.50')
    assert close(got.created_at, p.created_at)


async def test_get_accepts_string_ids(people):
    first = people[0]
    assert (await Person.get(str(first.id))).name == 'ann'
    assert await Person.get('999999' if DBMS.Database.dbms != 'mongodb' else str(ObjectId())) is None


async def test_save_updates_existing_record(people):
    ann = people[0]
    before = ann.updated_at
    ann.age = 32
    ann.tags.append('new')
    await ann.save()
    assert await Person.count() == 4
    got = await Person.get(ann.id)
    assert got.age == 32 and got.tags == ['a', 'new']
    assert got.updated_at >= before


async def test_save_with_new_explicit_id_inserts(db):
    await Person.create_table_async()
    new_id = 4242 if db.dbms != 'mongodb' else str(ObjectId())
    await Person(id=new_id, name='fixed').save()
    assert (await Person.get(new_id)).name == 'fixed'


async def test_find_with_operators(people):
    assert {p.name for p in await Person.find({'age': {'$gte': 31}})} == {'ann', 'cy'}
    assert {p.name for p in await Person.find_many({'$or': [{'age': 25}, {'age': None}]})} == {'bob', 'di'}
    assert {p.name for p in await Person.find({'name': {'$in': ['ann', 'cy']}})} == {'ann', 'cy'}
    assert [p.name for p in await Person.find({'name': {'$like': 'a%'}})] == ['ann']
    ids = [people[0].id, people[1].id]
    assert {p.name for p in await Person.find({'id': {'$in': ids}})} == {'ann', 'bob'}


async def test_sort_skip_limit(people):
    assert [p.name for p in await Person.find_many(sort='-score')] == ['cy', 'bob', 'ann', 'di']
    assert [p.name for p in await Person.find_many(sort='name', skip=1, limit=2)] == ['bob', 'cy']
    assert [p.name for p in await Person.all(sort=[('score', 1)], limit=1)] == ['di']


async def test_find_one_and_all(people):
    assert (await Person.find_one({'name': 'bob'})).age == 25
    assert (await Person.find_one(sort='-age')).name in ('cy', 'di')  # NULL ordering differs per database
    assert await Person.find_one({'name': 'zed'}) is None
    assert len(await Person.all()) == 4


async def test_count_and_sum(people):
    assert await Person.count() == 4
    assert await Person.count({'age': {'$gt': 30}}) == 2
    assert await Person.sum('score') == pytest.approx(7.0)
    assert await Person.sum('age', {'name': {'$in': ['ann', 'bob']}}) == 56
    assert await Person.sum('age', {'name': 'zed'}) == 0


async def test_update_one_and_many(people):
    assert await Person.update_one({'age': {'$gt': 20}}, {'active': False}) == 1
    assert await Person.count({'active': False}) == 1
    assert await Person.update_many({'tags': {'$ne': None}}, {'score': 9.0}) == 4
    assert await Person.sum('score') == pytest.approx(36.0)
    assert await Person.update_one({'name': 'zed'}, {'age': 1}) == 0


async def test_update_sets_updated_at(people):
    before = (await Person.get(people[0].id)).updated_at
    await Person.update_one({'id': people[0].id}, {'age': 50})
    assert (await Person.get(people[0].id)).updated_at > before


async def test_update_upsert(people):
    await Person.update_one({'name': 'eve'}, {'age': 20, 'score': 1.0}, upsert=True)
    eve = await Person.find_one({'name': 'eve'})
    assert eve is not None and eve.age == 20


async def test_instance_update(people):
    bob = people[1]
    await bob.update({'age': 26, 'tags': ['z']})
    assert bob.age == 26
    got = await Person.get(bob.id)
    assert got.age == 26 and got.tags == ['z']


async def test_delete_and_delete_many(people):
    assert await people[0].delete() == 1
    assert await Person.get(people[0].id) is None
    assert await Person.delete_many({'age': {'$lt': 41}}) == 2
    assert [p.name for p in await Person.all()] == ['di']


async def test_remove(people):
    assert await people[0].remove({'name': 'bob'}) == 1
    assert await Person.count() == 3


async def test_insert_and_insert_many(db):
    await Person.create_table_async()
    new_id = await Person.insert({'name': 'raw', 'age': 5})
    assert (await Person.get(new_id)).name == 'raw'
    made = await Person.insert_many([{'name': 'm1'}, Person(name='m2', tags=['t'])])
    assert [m.name for m in made] == ['m1', 'm2'] and all(m.id is not None for m in made)
    assert (await Person.get(made[1].id)).tags == ['t']


async def test_json(people):
    data = people[1].json()
    assert data['name'] == 'bob' and data['id'] == str(people[1].id)
    assert isinstance(data['created_at'], str)
    acc = Account(username='kofi', email='k@x.io', password='Secret#123')
    assert 'password' not in acc.json()


async def test_field_validators_run_on_save(db):
    await Account.create_table_async()
    acc = await Account(username='kofi', email='kofi@example.com', password='Str0ng!pass').save()
    assert acc.display == 'kofi <kofi@example.com>'  # ComputedField
    assert (await Account.get(acc.id)).display == 'kofi <kofi@example.com>'
    for bad in [dict(username='kofi2', email='not-an-email', password='Str0ng!pass'),
                dict(username='k', email='k@example.com', password='Str0ng!pass'),
                dict(username='kofi3', email='k3@example.com', password='weak'),
                dict(username='kofi4', email='k4@example.com', password='Str0ng!pass', level=11),
                dict(email='k5@example.com', password='Str0ng!pass')]:
        with pytest.raises(ValueError):
            await Account(**bad).save()
    assert await Account.count() == 1


async def test_unique_field_creates_unique_index(db):
    await Account.create_table_async()
    await Account(username='kofi', email='a@example.com', password='Str0ng!pass').save()
    with pytest.raises(Exception):
        await Account(username='kofi', email='b@example.com', password='Str0ng!pass').save()


async def test_hooks_run_and_are_per_model(db):
    await Hooked.create_table_async()
    await Person.create_table_async()
    calls = []

    @Hooked.before_save
    async def fill_note(instance):
        instance.note = f'saved {instance.name}'
        calls.append('before_save')

    @Hooked.after_save
    def record(instance):  # sync hooks work too
        calls.append('after_save')

    @Hooked.before_delete
    async def bd(instance):
        calls.append('before_delete')

    @Hooked.after_delete
    async def ad(instance):
        calls.append('after_delete')

    h = await Hooked(name='x').save()
    assert (await Hooked.get(h.id)).note == 'saved x'
    await Person(name='not hooked').save()
    await h.delete()
    assert calls == ['before_save', 'after_save', 'before_delete', 'after_delete']
    Hooked.__dict__['_odbms_hooks'].clear()


async def test_transactions_with_models(db, mongo_supports_transactions):
    await Person.create_table_async()
    with pytest.raises(RuntimeError):
        async with db.transaction():
            await Person(name='t1').save()
            await Person(name='t2').save()
            raise RuntimeError('boom')
    assert await Person.count() == 0
    async with db.transaction():
        await Person(name='t1').save()
    assert await Person.count() == 1


async def test_dynamic_fields(db):
    p = Person(name='dyn', nickname='d')
    assert p.nickname == 'd' and p.model_dump()['nickname'] == 'd'
    p.extra = 5
    assert p.model_dump()['extra'] == 5
    with pytest.raises(AttributeError):
        p.unknown_attribute
    if db.dbms == 'mongodb':  # documents can hold fields the model doesn't declare
        await p.save()
        assert (await Person.get(p.id)).nickname == 'd'


async def test_normalise(db):
    params = Person.normalise({'id': '5', 'name': 'x'}, 'params')
    row = Person.normalise({'_id': ObjectId('65a000000000000000000000'), 'name': 'x', '_dynamic_fields': {}})
    assert row == {'id': '65a000000000000000000000', 'name': 'x'}
    if db.dbms == 'mongodb':
        oid = '65a000000000000000000000'
        assert Person.normalise({'id': oid}, 'params') == {'_id': ObjectId(oid)}
        assert Person.normalise({'id': {'$in': [oid]}}, 'params') == {'_id': {'$in': [ObjectId(oid)]}}
        # A None id must match nothing, not be dropped (an empty filter matches every document).
        assert Person.normalise({'id': None, 'name': 'x'}, 'params') == {'_id': None, 'name': 'x'}
    else:
        assert params == {'id': 5, 'name': 'x'}


async def test_drop_table(db):
    await Plain.create_table_async()
    await Plain(name='x').save()
    await Plain.drop_table_async()
    assert not await db.table_exists('custom_plain')
    await Plain.create_table_async()
    await Plain(name='x').save()
    await Model.drop_physical_store_async('custom_plain')
    assert not await db.table_exists('custom_plain')


async def test_alter_table(db):
    if db.dbms == 'mongodb':
        pytest.skip('collections have no columns')
    await Plain.create_table_async()
    await Plain.alter_table_async({'nickname': str, 'level': int})
    cols = await db.columns('custom_plain')
    assert 'nickname' in cols and 'level' in cols
    await Plain.alter_table_async({'level': float}, drop=['nickname'])
    cols = await db.columns('custom_plain')
    assert 'nickname' not in cols and 'name' in cols  # columns not mentioned are kept
    await Plain(name='still here').save()
    assert await Plain.count() == 1


async def test_awaitable_sync_helpers_inside_a_loop(db):
    await Plain.create_table()
    assert await db.table_exists('custom_plain') or db.dbms == 'mongodb'
    await Plain.drop_table()


async def test_model_requires_initialised_database():
    await DBMS.disconnect_async()
    with pytest.raises(RuntimeError):
        await Person.all()


async def test_unsaved_instance_cannot_update_or_delete_other_rows(people):
    with pytest.raises(ValueError):
        await Person(name='ghost').delete()
    with pytest.raises(ValueError):
        await Person(name='ghost').update({'name': 'x'})
    assert await Person.get(None) is None
    assert await Person.count() == 4
    assert sorted(p.name for p in await Person.all()) == ['ann', 'bob', 'cy', 'di']


async def test_null_in_optional_field_with_default_stays_none(db):
    class Labelled(Model):
        name: str
        label: Optional[str] = 'default'

    await Labelled.create_table_async()
    saved = await Labelled(name='n', label=None).save()
    loaded = await Labelled.get(saved.id)
    assert loaded.label is None
    await loaded.save()
    assert (await Labelled.get(saved.id)).label is None


async def test_adding_a_field_with_default_backfills_existing_rows(db):
    if db.dbms == 'mongodb':
        pytest.skip('collections have no columns')

    class Widget(Model):
        name: str

    await Widget.create_table_async()
    await Widget(name='old').save()

    class Widget(Model):  # noqa: F811 - a later version of the same model
        name: str
        size: int = 7
        kind: str = 'basic'

    await Widget.create_table_async()
    old = await Widget.find_one({'name': 'old'})
    assert old.size == 7 and old.kind == 'basic'
    assert await Widget.count({'size': 7}) == 1


async def test_adding_a_required_field_to_a_table_with_rows_is_refused(db):
    if db.dbms == 'mongodb':
        pytest.skip('collections have no columns')

    class Gizmo(Model):
        name: str

    await Gizmo.create_table_async()
    await Gizmo(name='old').save()

    class Gizmo(Model):  # noqa: F811
        name: str
        serial: str

    with pytest.raises(RuntimeError, match='serial'):
        await Gizmo.create_table_async()
    assert 'serial' not in await db.columns('gizmos')
    await Gizmo.delete_many({})
    await Gizmo.create_table_async()  # an empty table can take the column
    assert 'serial' in await db.columns('gizmos')


async def test_save_with_explicit_id_concurrently(db):
    import asyncio
    await Plain.create_table_async()
    explicit = '65a000000000000000000001' if db.dbms == 'mongodb' else 41
    results = await asyncio.gather(*(Plain(id=explicit, name=f'n{i}').save() for i in range(5)),
                                   return_exceptions=True)
    assert not [r for r in results if isinstance(r, BaseException)]
    assert await Plain.count() == 1


async def test_cascade_delete_is_atomic(db):
    if db.dbms == 'mongodb':
        pytest.skip('MongoDB cascades run without a transaction')
    from models import Article, Author
    for m in (Author, Article):
        await m.create_table_async()
    editor = await Author(name='ed').save()
    article = await Article(title='t', editor=editor).save()

    def boom(_):
        raise RuntimeError('hook failed')

    Article.before_delete(boom)
    try:
        with pytest.raises(RuntimeError):
            await article.delete(cascade=True)
    finally:
        Article.__dict__['_odbms_hooks']['before_delete'].remove(boom)
    assert await Author.count() == 1 and await Article.count() == 1


def test_json_exclude(db):
    p = Person(name='ann', secret_token='s')
    assert 'secret_token' in p.json()
    assert 'secret_token' not in p.json(exclude=['secret_token'])


async def test_sqlite_stores_datetimes_in_iso_format(db):
    if db.dbms != 'sqlite':
        pytest.skip('SQLite text storage')
    await Person.create_table_async()
    when = datetime(2024, 5, 6, 7, 8, 9)
    await Person(name='t', last_seen=when).save()
    rows = await db.query('SELECT last_seen FROM people')
    assert rows[0]['last_seen'] == '2024-05-06T07:08:09'
    assert await Person.count({'last_seen': {'$gte': datetime(2024, 5, 6, 7, 0)}}) == 1


def test_legacy_list_values_are_read():
    assert Person._decode_json('a::b', List[str]) == ['a', 'b']
    assert Person._decode_json('5', List[str]) == ['5']
    assert Person._decode_json('["x"]', List[str]) == ['x']
    assert Person._decode_json('null', List[str]) == ['null']
    assert Person._decode_json('{}', List[str]) == ['{}']
