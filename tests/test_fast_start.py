"""Importing odbms and reading rows without work that isn't needed."""
import gc
import subprocess
import sys
import textwrap
import typing
import weakref
from datetime import datetime
from typing import Optional

import pydantic
import pytest

from odbms import DBMS, Model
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


@pytest.mark.parametrize('name, driver', [('SQLiteDB', None), ('PostgresqlDB', 'asyncpg'),
                                          ('MysqlDB', 'aiomysql'), ('MongoDB', 'pymongo')])
def test_importing_one_backend_leaves_the_other_drivers_alone(name, driver):
    drivers = ('pymongo', 'asyncpg', 'aiomysql')
    loaded = _run(f'''
        import sys
        from odbms.orms import {name}
        print(sorted(m for m in {drivers!r} if m in sys.modules))
    ''')
    assert loaded == repr([driver] if driver else [])


def test_dbms_type_hints_resolve():
    hints = typing.get_type_hints(DBMS)
    from odbms.database import Database
    assert hints['Database'] == Optional[Database]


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
        import sys, typeguard, inflect
        before, real = sys.modules['inflect'], typeguard.typechecked
        swaps = []
        class Watch(type(typeguard)):
            def __setattr__(self, name, value):
                swaps.append(name)
                super().__setattr__(name, value)
        typeguard.__class__ = Watch
        from odbms import Model
        class Agent(Model): pass
        print(Agent.table_name(), sys.modules['inflect'] is before, typeguard.typechecked is real, swaps)
    ''') == 'agents True True []'


def test_threads_loading_inflect_at_once_leave_typeguard_as_it_was():
    for _ in range(5):
        assert _run('''
            import threading, typeguard
            real = typeguard.typechecked
            from odbms import model
            barrier = threading.Barrier(8)
            def load():
                barrier.wait()
                model._plural('person')
            threads = [threading.Thread(target=load) for _ in range(8)]
            for t in threads: t.start()
            for t in threads: t.join()
            print(typeguard.typechecked is real, model._plural('person'))
        ''') == 'True people'


def test_a_failing_inflect_import_restores_typeguard_and_leaves_nothing_half_imported():
    assert _run('''
        import sys, importlib.abc, typeguard
        real = typeguard.typechecked
        class Broken(importlib.abc.MetaPathFinder):
            def find_spec(self, name, path, target=None):
                if name == 'inflect' or name.startswith('inflect.'):
                    raise ImportError('broken inflect')
        sys.meta_path.insert(0, Broken())
        from odbms import model
        try:
            model._load_inflect()
        except ImportError as error:
            print(error)
        print(typeguard.typechecked is real, [m for m in sys.modules if m.split('.')[0] == 'inflect'])
    ''').splitlines() == ['broken inflect', 'True []']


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
        when: 'Optional[LaterWhen]' = None

    first = model_module._row_plan(Later)  # LaterWhen isn't defined yet: the field can't be read as a datetime
    assert 'when' not in first.datetimes

    global LaterWhen
    LaterWhen = datetime
    try:
        Later.model_rebuild()
        again = model_module._row_plan(Later)
    finally:
        del LaterWhen
    assert again is not first and again.fields is Later.model_fields
    assert 'when' in again.datetimes


def test_the_plan_belongs_to_its_own_class():
    class Parent(Model):
        title: str = ''

    class Child(Parent):
        seen_at: Optional[datetime] = None

    parent = model_module._row_plan(Parent)
    child = model_module._row_plan(Child)
    assert child is not parent and 'seen_at' in child.datetimes and 'seen_at' not in parent.datetimes


@pytest.mark.skipif(tuple(int(p) for p in pydantic.VERSION.split('.')[:2]) < (2, 12),
                    reason='pydantic 2.11 itself keeps a self-referencing BaseModel alive')
def test_a_model_that_refers_to_itself_can_be_collected():
    class SelfRef(Model):
        children: list['SelfRef'] = []

    model_module._row_plan(SelfRef)
    ref = weakref.ref(SelfRef)
    model_module._registry.pop(SelfRef.__name__, None)
    model_module._registry.pop(f'{SelfRef.__module__}.SelfRef', None)
    del SelfRef
    gc.collect()
    assert ref() is None


def test_backends_still_import_from_dbms():
    out = subprocess.run([sys.executable, '-W', 'ignore', '-c', '''
import sys
from odbms.dbms import SQLiteDB
from odbms.orms.sqlitedb import SQLiteDB as Real
assert SQLiteDB is Real
assert 'pymongo' not in sys.modules and 'asyncpg' not in sys.modules and 'aiomysql' not in sys.modules
import odbms.dbms
for name in ('MongoDB', 'MysqlDB', 'PostgresqlDB'):
    assert hasattr(odbms.dbms, name), name
try:
    from odbms.dbms import Nope
except ImportError:
    pass
else:
    raise SystemExit('Nope imported')
'''], capture_output=True, text=True, timeout=120)
    assert out.returncode == 0, out.stderr[-2000:]
