"""Importing odbms and reading rows without work that isn't needed."""
import subprocess
import sys
import textwrap
from datetime import datetime
from typing import Optional

from odbms import Model
from odbms import model as model_module


def _run(code: str) -> str:
    out = subprocess.run([sys.executable, '-W', 'ignore', '-c', textwrap.dedent(code)],
                         capture_output=True, text=True, timeout=120)
    assert out.returncode == 0, out.stderr[-2000:]
    return out.stdout.strip()


def test_import_leaves_drivers_and_inflect_for_first_use():
    assert _run('''
        import sys, odbms
        from odbms import DBMS, Model
        print(sorted(m for m in ('pymongo', 'asyncpg', 'aiomysql', 'inflect') if m in sys.modules))
    ''') == '[]'


def test_a_backend_is_imported_when_it_is_chosen():
    assert _run('''
        import sys
        from odbms import DBMS
        DBMS.initialize('sqlite', database=':memory:')
        print(type(DBMS.Database).__name__, sorted(m for m in ('pymongo', 'asyncpg', 'aiomysql') if m in sys.modules))
        from odbms.orms import MongoDB, MysqlDB, PostgresqlDB, SQLiteDB
        import odbms.orms
        print(MongoDB.__name__, MysqlDB.__name__, PostgresqlDB.__name__, SQLiteDB.__name__, 'MongoDB' in dir(odbms.orms))
        try:
            odbms.orms.Oracle
        except AttributeError:
            print('no Oracle')
    ''').splitlines() == ['SQLiteDB []', 'MongoDB MysqlDB PostgresqlDB SQLiteDB True', 'no Oracle']


def test_table_names_are_the_same_and_typeguard_is_left_as_it_was():
    assert _run('''
        import typeguard
        calls = []
        real = typeguard.typechecked
        def counting(*args, **kwargs):
            calls.append(1)
            return real(*args, **kwargs)
        typeguard.typechecked = counting
        from odbms import Model
        class TaskRun(Model): pass
        class Person(Model): pass
        class ChatIndex(Model): pass
        class Memory(Model): pass
        print(TaskRun.table_name(), Person.table_name(), ChatIndex.table_name(), Memory.table_name())
        print(len(calls), typeguard.typechecked is counting)
    ''').splitlines() == ['task_runs people chat_indexes memories', '0 True']


def test_inflect_already_imported_is_used_as_it_is():
    assert _run('''
        import inflect
        from odbms import Model
        class Agent(Model): pass
        print(Agent.table_name())
    ''') == 'agents'


class Note(Model):
    title: str = ''
    tags: list[str] = []
    meta: Optional[dict] = None
    seen_at: Optional[datetime] = None
    stars: int = 0


async def test_rows_are_read_the_same_with_the_per_class_plan(db):
    plan = model_module._row_plan(Note)
    assert plan is model_module._row_plan(Note), 'worked out once per class'
    assert {'seen_at', 'created_at', 'updated_at'} <= plan.datetimes
    assert set(plan.json) == {'tags', 'meta'}
    assert {'title', 'tags', 'stars'} <= plan.not_none and 'meta' not in plan.not_none

    row = {'id': 1, 'title': None, 'tags': '["a", "b"]', 'meta': '{"k": 1}', 'seen_at': '2026-01-02T03:04:05',
           'stars': None, 'created_at': '2026-01-01 00:00:00', 'updated_at': '2026-01-01T00:00:00', 'extra': 'kept'}
    note = Note(**Note.normalise(row))
    assert (note.title, note.tags, note.meta, note.stars) == ('', ['a', 'b'], {'k': 1}, 0)
    assert note.seen_at == datetime(2026, 1, 2, 3, 4, 5) and note.created_at == datetime(2026, 1, 1)
    assert note.extra == 'kept'
    assert Note(**Note.normalise({'id': 2, 'tags': '', 'meta': None})).tags == [], "0.5's empty list"

    await Note.create_table()
    saved = Note(title='kept', tags=['x'], meta={'a': [1, 2]}, seen_at=datetime(2026, 5, 6, 7, 8, 9), stars=3)
    await saved.save()
    read = (await Note.find({'title': 'kept'}))[0]
    assert (read.tags, read.meta, read.seen_at, read.stars) == (['x'], {'a': [1, 2]}, datetime(2026, 5, 6, 7, 8, 9), 3)


def test_a_rebuilt_model_gets_a_new_plan():
    class Later(Model):
        when: Optional[datetime] = None

    first = model_module._row_plan(Later)
    Later.model_rebuild(force=True)
    again = model_module._row_plan(Later)
    assert 'when' in again.datetimes and again.fields is Later.model_fields
    assert first.fields is again.fields or first is not again
