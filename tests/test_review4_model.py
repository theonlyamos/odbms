"""Regressions for the fourth review of the model layer (stored ids on save, backfills, cascades)."""
import asyncio
import contextvars
import sqlite3

import pytest
from pydantic import Field

from odbms import Model, OneToOne


class R4Thing(Model):
    name: str = ''


class R4DocV1(Model):
    __table_name__ = 'r4_docs'
    name: str = ''


class R4Post(Model):
    status: str = 'draft'


class R4Node(Model):
    name: str = ''
    next = OneToOne('R4Node', cascade=True)


_on_post_delete: list = []
_deleted_nodes: list = []


@R4Post.before_delete
async def _post_deleted(post):
    for hook in _on_post_delete:
        await hook(post)


@R4Node.before_delete
def _node_deleted(node):
    _deleted_nodes.append(node.name)


def sql_only(db):
    if db.dbms == 'mongodb':
        pytest.skip('MongoDB has no columns to add')


async def raw_labels(db):
    """label of every r4_docs row as stored (a NULL would otherwise load as the field's default)."""
    return [r['label'] for r in await db.find('r4_docs', {}, sort='id')]


# 1. save() takes the id the insert stored, so saving again updates that row instead of adding one
async def test_saving_an_explicit_id_twice_keeps_one_row(db):
    await R4Thing.create_table_async()
    # MySQL's AUTO_INCREMENT allocates an id for an explicit 0; everywhere else the explicit id is kept.
    thing = await R4Thing(id=0 if db.dbms == 'mysql' else 7, name='a').save()
    assert thing.id == (1 if db.dbms == 'mysql' else 7)
    thing.name = 'b'
    await thing.save()
    assert [t.name for t in await R4Thing.find()] == ['b']
    assert (await R4Thing.get(thing.id)).name == 'b'


# 2. a factory backfill reads the rows under its own lock: a row committed just before isn't skipped
async def test_factory_backfill_includes_row_committed_before_its_lock(db, monkeypatch):
    sql_only(db)

    class R4DocV2(Model):
        __table_name__ = 'r4_docs'
        name: str = ''
        label: str = Field(default_factory=lambda data: data['name'].upper())

    await R4DocV1.create_table_async()
    await R4DocV1(name='a').save()
    late = []

    async def insert_late_row():
        if not late:
            late.append(await db.insert_one('r4_docs', {'name': 'late'}))

    # Another writer commits a row at the last moment before the schema change: before its transaction
    # begins (SQLite/PostgreSQL), or before its first ALTER (MySQL, where DDL has no transaction).
    begin, query = db.begin_transaction, db.query

    async def late_then_begin():
        await insert_late_row()
        await begin()

    async def late_then_query(sql, params=None):
        if sql.startswith('ALTER'):
            await insert_late_row()
        return await query(sql, params)

    if db.dbms == 'mysql':
        monkeypatch.setattr(db, 'query', late_then_query)
    else:
        monkeypatch.setattr(db, 'begin_transaction', late_then_begin)
    await R4DocV2.create_table_async()
    assert late
    assert await raw_labels(db) == ['A', 'LATE']


# 2b. while SQLite backfills, a second connection can't commit a row the backfill has already read past
async def test_factory_backfill_holds_off_second_sqlite_writer(db, settings):
    if db.dbms != 'sqlite':
        pytest.skip('second-connection scenario for SQLite')
    outcome = []

    def make_label(data):
        if not outcome:  # the rows are read by now: try to slip one in from another connection
            other = sqlite3.connect(settings['database'], timeout=0)
            try:
                other.execute("INSERT INTO r4_docs (name) VALUES ('late')")
                other.commit()
                outcome.append('inserted')
            except sqlite3.OperationalError:
                outcome.append('locked')
            finally:
                other.close()
        return data['name'].upper()

    class R4DocV3(Model):
        __table_name__ = 'r4_docs'
        name: str = ''
        label: str = Field(default_factory=make_label)

    await R4DocV1.create_table_async()
    await R4DocV1(name='a').save()
    await R4DocV3.create_table_async()
    assert outcome == ['locked']
    assert await raw_labels(db) == ['A']


# 3. a backfill that fails after its column was added is redone by a retry (literal and factory defaults)
@pytest.mark.parametrize('kind', ['literal', 'factory'])
async def test_failed_backfill_is_completed_on_retry(db, kind):
    sql_only(db)

    class R4DocV4(Model):
        __table_name__ = 'r4_docs'
        name: str = ''
        label: str = 'x' if kind == 'literal' else Field(default_factory=lambda: 'x')

    await R4DocV1.create_table_async()
    for name in ('a', 'b'):
        await R4DocV1(name=name).save()
    drop_trigger = 'DROP TRIGGER r4_reject'
    if db.dbms == 'sqlite':
        await db.query("CREATE TRIGGER r4_reject BEFORE UPDATE ON r4_docs BEGIN SELECT RAISE(ABORT, 'rejected'); END")
    elif db.dbms == 'mysql':
        await db.query("CREATE TRIGGER r4_reject BEFORE UPDATE ON r4_docs FOR EACH ROW "
                       "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'rejected'")
    else:
        await db.query("CREATE OR REPLACE FUNCTION r4_reject_fn() RETURNS trigger AS "
                       "$$ BEGIN RAISE EXCEPTION 'rejected'; END $$ LANGUAGE plpgsql")
        await db.query('CREATE TRIGGER r4_reject BEFORE UPDATE ON r4_docs '
                       'FOR EACH ROW EXECUTE FUNCTION r4_reject_fn()')
        drop_trigger += ' ON r4_docs'
    with pytest.raises(Exception, match='rejected'):
        await R4DocV4.create_table_async()
    await db.query(drop_trigger)
    await R4DocV4.create_table_async()
    assert await raw_labels(db) == ['x', 'x']


# 4. a bulk cascade never deletes a row that stopped matching its filter after it was selected
async def test_bulk_cascade_spares_row_that_stopped_matching(db):
    if db.dbms == 'mongodb':
        pytest.skip('MongoDB cascades run without a transaction (documented in Model.delete_many)')
    await R4Post.create_table_async()
    post = await R4Post(status='draft').save()
    published = []

    async def publish(_post):
        # Another client (fresh context: outside the cascade's transaction) publishes the selected draft.
        update = R4Post.update_one({'id': post.id}, {'status': 'published'})
        published.append(asyncio.get_running_loop().create_task(update, context=contextvars.Context()))
        await asyncio.wait(published, timeout=0.5)

    _on_post_delete.append(publish)
    try:
        await R4Post.delete_many({'status': 'draft'}, cascade=True)
    finally:
        _on_post_delete.clear()
    # Either the publish had to wait for the cascade and found no post left, or it won and the post stays.
    matched, survivor = await published[0], await R4Post.get(post.id)
    assert matched == 0 or (survivor is not None and survivor.status == 'published')


# 5. a cascade that leads back to a record it is already deleting stops there
@pytest.mark.parametrize('size', [1, 2])
async def test_cascade_through_relationship_cycle(db, size):
    await R4Node.create_table_async()
    nodes = [await R4Node(name=f'n{i}').save() for i in range(size)]
    for i, node in enumerate(nodes):
        node.next = nodes[(i + 1) % size]  # size 1: the node points at itself
        await node.save()
    await R4Node(name='other').save()
    _deleted_nodes.clear()
    assert await nodes[0].delete(cascade=True) == 1
    assert sorted(_deleted_nodes) == [f'n{i}' for i in range(size)]  # each record's hooks ran once
    assert [n.name for n in await R4Node.find()] == ['other']
