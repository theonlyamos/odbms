"""Regressions for the second review of the model layer, run against every backend unless marked."""
import itertools
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import List

import pytest
from pydantic import Field

from odbms import ManyToOne, Model, OneToMany, OneToOne


class RvChild(Model):
    name: str = ''


class RvParent(Model):
    name: str = ''
    child = OneToOne('RvChild', cascade=True)


class RvStage(Enum):
    READY = 1
    DONE = 2


class RvItem(Model):
    name: str = ''
    tags: List[str] = []
    stage: RvStage = RvStage.READY
    amount: Decimal = Decimal('0')


class RvUserProfile(Model):
    pass


class RvNamed(Model):
    __table_name__ = 'rvnameds'  # the 0.5 name


def sql_only(db):
    if db.dbms == 'mongodb':
        pytest.skip('MongoDB has no columns to add')


# 1. update() must not move the instance onto another record
async def test_update_rejects_id_change(db):
    await RvChild.create_table_async()
    a = await RvChild(name='a').save()
    b = await RvChild(name='b').save()
    for key in ('id', '_id'):
        with pytest.raises(ValueError):
            await a.update({key: b.id, 'name': 'x'})
    assert (await RvChild.get(a.id)).name == 'a'  # rejected before writing
    await a.update({'id': a.id, 'name': 'a2'})   # the same id is fine
    await a.delete()
    assert (await RvChild.get(b.id)).name == 'b'


# 2. cascades follow the relationship ids in storage, not a stale in-memory copy
async def test_cascade_uses_stored_relationship_ids(db):
    for model in (RvChild, RvParent):
        await model.create_table_async()
    old = await RvChild(name='old').save()
    new = await RvChild(name='new').save()
    parent = await RvParent(name='p', child=old).save()
    stale = await RvParent.get(parent.id)
    fresh = await RvParent.get(parent.id)
    fresh.child = new
    await fresh.save()
    await stale.delete(cascade=True)
    assert await RvChild.get(new.id) is None
    assert (await RvChild.get(old.id)).name == 'old'


# 3. exclude applies to loaded relationships
def test_json_exclude_skips_relationship():
    parent = RvParent(name='p', child=RvChild(id=1, name='c'))
    assert parent.json()['child']['name'] == 'c'
    assert 'child' not in parent.json(exclude=['child'])


# 4. names stay snake_case; __table_name__ keeps a 0.5 table (README 'Upgrading from 0.5')
def test_table_name_snake_case_with_0_5_override():
    assert RvUserProfile.table_name() == 'rv_user_profiles'
    assert RvNamed.table_name() == 'rvnameds'


# 5. a relationship added to an existing table gets its id column
async def test_reconcile_adds_relationship_column(db):
    sql_only(db)

    class RvPostV1(Model):
        __table_name__ = 'rv_posts'
        title: str = ''

    class RvPostV2(Model):
        __table_name__ = 'rv_posts'
        title: str = ''
        author = ManyToOne('RvChild')

    await RvChild.create_table_async()
    await RvPostV1.create_table_async()
    await RvPostV2.create_table_async()
    assert 'author_id' in await db.columns('rv_posts')
    author = await RvChild(name='ama').save()
    post = await RvPostV2(title='t', author=author).save()
    assert (await RvPostV2.get(post.id)).author_id == author.id


# 6. 0.5 stored an empty list as ''
def test_empty_string_decodes_to_empty_list():
    class RvHolder(Model):
        tags: List[str] = []
        kids = OneToMany('RvChild')

    holder = RvHolder(tags='', kids_ids='')
    assert holder.tags == [] and holder.kids_ids == []


# 7. every insert path stores timestamps
async def test_insert_and_upsert_store_timestamps(db):
    await RvItem.create_table_async()
    new_id = await RvItem.insert({'name': 'raw'})
    await RvItem.update_one({'name': 'one'}, {'tags': ['a']}, upsert=True)
    await RvItem.update_many({'name': 'many'}, {'tags': ['b']}, upsert=True)
    for conditions in ({'id': new_id}, {'name': 'one'}, {'name': 'many'}):
        row = await db.find_one(RvItem.table_name(), RvItem.normalise(conditions, 'params'))
        assert row['created_at'] is not None and row['updated_at'] is not None
        first, second = await RvItem.find_one(conditions), await RvItem.find_one(conditions)
        assert first.created_at == second.created_at


# 7. an upsert never overwrites created_at of a record another writer inserted between its calls
async def test_upsert_keeps_created_at_of_concurrent_insert(db, monkeypatch):
    await RvItem.create_table_async()
    old, original, raced = datetime(2020, 1, 1), db.update_one, []

    async def racing(table, conditions, data, upsert=False, **kwargs):
        count = await original(table, conditions, data, upsert=upsert, **kwargs)
        if not raced:  # right after the first (non-upsert) attempt misses, someone else inserts the record
            raced.append(await RvItem.insert({'name': 'race', 'created_at': old}))
        return count

    monkeypatch.setattr(db, 'update_one', racing)
    await RvItem.update_one({'name': 'race'}, {'tags': ['x']}, upsert=True)
    monkeypatch.undo()
    rows = await RvItem.find({'name': 'race'})
    assert len(rows) == 1
    assert rows[0].created_at == old and rows[0].tags == ['x']


async def test_upsert_inserts_created_at_with_the_row(db):
    await RvItem.create_table_async()
    await RvItem.update_one({'name': 'fresh'}, {'tags': ['y']}, upsert=True)
    row = await db.find_one(RvItem.table_name(), {'name': 'fresh'})  # raw row, no model defaults
    assert row['created_at'] is not None and row['updated_at'] is not None


# 8. sorting by id works on MongoDB too
async def test_sort_by_id(db):
    await RvItem.create_table_async()
    ids = [(await RvItem(name=n).save()).id for n in ('a', 'b', 'c')]
    assert (await RvItem.find_one(sort='-id')).id == ids[-1]
    assert [i.id for i in await RvItem.find(sort='-id')] == ids[::-1]
    assert [i.id for i in await RvItem.find(sort=[('id', -1)])] == ids[::-1]


# 9. default_factory backfills run per row, with that row's data
async def test_backfill_default_factory_per_row(db):
    sql_only(db)
    counter = itertools.count(1)

    class RvUserV1(Model):
        __table_name__ = 'rv_users'
        name: str = ''

    class RvUserV2(Model):
        __table_name__ = 'rv_users'
        name: str = ''
        slug: str = Field(default_factory=lambda data: data['name'].lower())
        serial: int = Field(default_factory=lambda: next(counter))

    await RvUserV1.create_table_async()
    for name in ('Ama', 'Kofi'):
        await RvUserV1(name=name).save()
    await RvUserV2.create_table_async()
    users = await RvUserV2.find(sort='id')
    assert [u.slug for u in users] == ['ama', 'kofi']
    assert sorted(u.serial for u in users) == [1, 2]


# 10/11. plain int Enums and Decimals round-trip exactly
async def test_enum_and_decimal_round_trip(db):
    assert Model.get_column_type(RvStage, 'sqlite') == 'INTEGER'
    await RvItem.create_table_async()
    exact = Decimal('12345678901234567890.123456789')
    item = await RvItem(name='x', stage=RvStage.DONE, amount=exact).save()
    loaded = await RvItem.get(item.id)
    assert loaded.stage is RvStage.DONE
    assert loaded.amount == exact


async def test_decimal_range_filters_compare_numerically(db):
    await RvItem.create_table_async()
    for amount in ('9', '10', '100'):
        await RvItem(name=amount, amount=Decimal(amount)).save()
    names = lambda items: sorted(i.name for i in items)
    assert names(await RvItem.find({'amount': {'$gt': Decimal('9')}})) == ['10', '100']
    assert names(await RvItem.find({'amount': {'$lt': Decimal('10')}})) == ['9']
    assert names(await RvItem.find({'amount': {'$gte': Decimal('10'), '$lte': Decimal('100')}})) == ['10', '100']
