"""Regressions for the third review of the model layer (ids by stored type, cascade locking, backfills)."""
import asyncio
import contextvars
from typing import List

import pytest
from pydantic import Field

from odbms import ManyToOne, Model, OneToOne


class R3Owner(Model):
    name: str = ''


class R3Pet(Model):
    name: str = ''
    owner = ManyToOne('R3Owner')


class R3Kid(Model):
    name: str = ''


class R3Holder(Model):
    name: str = ''
    kid = OneToOne('R3Kid', cascade=True)


_on_kid_delete: list = []


@R3Kid.before_delete
async def _kid_deleted(kid):
    for hook in _on_kid_delete:
        await hook(kid)


def mongo_only(db):
    if db.dbms != 'mongodb':
        pytest.skip('SQL ids are integers: 1 and "1" are the same record there')


def sql_only(db):
    if db.dbms == 'mongodb':
        pytest.skip('MongoDB has no columns to add')


async def two_owners_one_and_text_one():
    await R3Owner.create_table_async()
    return await R3Owner(id=1, name='int').save(), await R3Owner(id='1', name='str').save()


# 1. update() compares ids by stored type and never moves the instance onto another document
async def test_update_rejects_same_looking_id_of_other_type(db):
    mongo_only(db)
    as_int, as_str = await two_owners_one_and_text_one()
    with pytest.raises(ValueError):
        await as_int.update({'id': '1', 'name': 'x'})
    assert as_int.id == 1
    await as_int.update({'id': 1, 'name': 'int2'})  # its own id is fine, and isn't assigned back
    assert as_int.id == 1
    await as_int.delete()
    assert (await R3Owner.get('1')).name == 'str'
    assert await R3Owner.get(1) is None


# 2. eager loading keeps the stored id type: owner 1 and owner '1' are different owners
async def test_eager_load_keeps_id_types_apart(db):
    mongo_only(db)
    as_int, as_str = await two_owners_one_and_text_one()
    await R3Pet.create_table_async()
    await R3Pet(name='rex', owner=as_int).save()
    await R3Pet(name='tom', owner=as_str).save()
    pets = {p.name: p for p in await R3Pet.find(eager_load=['owner'])}
    assert pets['rex'].owner.name == 'int'
    assert pets['tom'].owner.name == 'str'


# 3. a cascade locks the parent: a reassignment can't land between its read and its deletes
async def test_cascade_blocks_concurrent_reassignment(db):
    if db.dbms == 'mongodb':
        pytest.skip('MongoDB cascades run without a transaction (documented in Model._locked_self)')
    for model in (R3Kid, R3Holder):
        await model.create_table_async()
    old = await R3Kid(name='old').save()
    new = await R3Kid(name='new').save()
    holder = await R3Holder(name='h', kid=old).save()
    moved = []

    async def reassign(_kid):
        if moved:
            return
        # Another client (fresh context: outside the cascade's transaction) points the holder at new.
        update = R3Holder.update_one({'id': holder.id}, {'kid_id': new.id})
        moved.append(asyncio.get_running_loop().create_task(update, context=contextvars.Context()))
        await asyncio.wait(moved, timeout=0.5)

    _on_kid_delete.append(reassign)
    try:
        await holder.delete(cascade=True)
    finally:
        _on_kid_delete.clear()
    assert await moved[0] == 0  # it waited for the cascade and found no holder left
    assert await R3Kid.get(old.id) is None
    assert (await R3Kid.get(new.id)).name == 'new'


class R3DocV1(Model):
    __table_name__ = 'r3_docs'
    name: str = ''
    items: List[str] = []


# 4. backfills call default_factory the way pydantic does
async def test_backfill_factory_without_data_and_with_validated_data(db):
    sql_only(db)

    class R3DocV2(Model):
        __table_name__ = 'r3_docs'
        name: str = ''
        items: List[str] = []
        tags: List[str] = Field(default_factory=list)  # list takes an optional argument: not the data
        n_items: int = Field(default_factory=lambda data: len(data['items']))  # validated list, not JSON text

    await R3DocV1.create_table_async()
    await R3DocV1(name='a', items=['x', 'y']).save()
    await R3DocV2.create_table_async()
    (doc,) = await R3DocV2.find()
    assert doc.tags == [] and doc.n_items == 2


# 5. a failing factory leaves no half-filled column, so a retry backfills every row
async def test_backfill_failure_is_retried(db):
    sql_only(db)
    fail = ['b']

    def make_label(data):
        if data['name'] in fail:
            raise RuntimeError('boom')
        return data['name'].upper()

    class R3DocV3(Model):
        __table_name__ = 'r3_docs'
        name: str = ''
        items: List[str] = []
        label: str = Field(default_factory=make_label)

    await R3DocV1.create_table_async()
    for name in ('a', 'b'):
        await R3DocV1(name=name).save()
    with pytest.raises(RuntimeError):
        await R3DocV3.create_table_async()
    fail.clear()
    await R3DocV3.create_table_async()
    rows = await db.find('r3_docs', {}, sort='id')  # raw rows: a NULL would otherwise load as the default
    assert [r['label'] for r in rows] == ['A', 'B']
