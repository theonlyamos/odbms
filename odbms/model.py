import asyncio
import contextvars
import functools
import inspect
import json
import re
import threading
import uuid
from contextlib import nullcontext
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from importlib import import_module
from typing import (Annotated, Any, Callable, ClassVar, Dict, List, Optional, Self, Sequence, Type, Union, cast,
                    get_args, get_origin)

from bson.objectid import ObjectId
from pydantic import BaseModel, BeforeValidator, Field, model_validator

from .database import Sort, TextId, normalize_sort
from .dbms import DBMS
from .fields import ComputedField, Field as ModelField, ManyToMany, OneToMany, OneToOne, RelationshipField


_inflect_lock = threading.Lock()


def _load_inflect() -> Any:
    """Import inflect without typeguard's checks on it.

    inflect wraps 23 of its methods in typeguard's @typechecked, and each wrap re-reads and re-compiles
    the whole 4,000-line module: about a second of every program start, for checks that confirm a class
    name is text. With the decorator standing aside while inflect is imported, loading it takes a few
    hundredths of a second and it gives the same answers. A program that already imported inflect (or
    has no typeguard) gets it as it is.

    typeguard.typechecked is swapped for the length of the import, under a lock so that two threads
    loading inflect at once can't restore each other's stand-in. Code elsewhere that reads
    typeguard.typechecked during those few hundredths of a second would get the stand-in too, and the
    inflect odbms loaded raises TypeError rather than typeguard's TypeCheckError on a wrong argument.
    """
    import sys

    if 'inflect' in sys.modules:
        import inflect  # waits for another thread still importing it, where sys.modules would not
        return inflect
    with _inflect_lock:
        if 'inflect' not in sys.modules:
            try:
                import typeguard
            except Exception:
                typeguard = None
            if typeguard is not None:
                checked = typeguard.typechecked

                def unchecked(target: Any = None, **_options: Any) -> Any:
                    return (lambda inner: inner) if target is None else target

                typeguard.typechecked = unchecked
                try:
                    import inflect  # noqa: F401
                except ModuleNotFoundError as error:
                    if error.name == 'inflect':
                        raise
                    _forget_inflect(sys)
                except Exception:
                    _forget_inflect(sys)  # imported the usual way below, which reports the problem
                finally:
                    typeguard.typechecked = checked
        import inflect
        return inflect


def _forget_inflect(sys: Any) -> None:
    """Drop a half-imported inflect, submodules included, so the next import starts clean."""
    for name in [n for n in sys.modules if n == 'inflect' or n.startswith('inflect.')]:
        sys.modules.pop(name, None)


@functools.lru_cache(maxsize=None)
def _plural(word: str) -> str:
    """The plural of a word, as table names use it. inflect is loaded on the first call."""
    global _inflect
    if _inflect is None:
        engine = _load_inflect().engine()
        with _inflect_lock:
            if _inflect is None:
                _inflect = engine
    return _inflect.plural(word)


_inflect: Any = None
_registry: Dict[str, Type['Model']] = {}
# Records the cascade running in this task already reached: {(table, id type, id)}; None outside a cascade.
_cascading: contextvars.ContextVar = contextvars.ContextVar('odbms_cascading', default=None)


def _to_str_id(value: Any) -> Any:
    return str(value) if isinstance(value, ObjectId) else value


def _unwrap(annotation: Any) -> Any:
    """Strip Annotated[...] and Optional[...] down to the underlying type."""
    while True:
        origin = get_origin(annotation)
        if origin is Annotated:
            annotation = get_args(annotation)[0]
            continue
        if origin is Union or (origin is not None and getattr(origin, '__name__', '') == 'UnionType'):
            args = [a for a in get_args(annotation) if a is not type(None)]
            if len(args) == 1:
                annotation = args[0]
                continue
        return annotation


def _allows_none(annotation: Any) -> bool:
    """True if the annotation accepts None (Optional[...], X | None, Any)."""
    while get_origin(annotation) is Annotated:
        annotation = get_args(annotation)[0]
    if annotation is Any or annotation is type(None):
        return True
    origin = get_origin(annotation)
    if origin is Union or (origin is not None and getattr(origin, '__name__', '') == 'UnionType'):
        return any(_allows_none(a) for a in get_args(annotation))
    return False


def _is_json_type(annotation: Any) -> bool:
    t = _unwrap(annotation)
    origin = get_origin(t) or t
    return origin in (list, dict, set, tuple) or (inspect.isclass(t) and issubclass(t, BaseModel))


class _RowPlan:
    """What a model class needs to know to read a database row, worked out once per class.

    Reading a row asked, for each of its columns, whether the field is a datetime, holds JSON, or can
    be None: a walk through typing's generics every time. A list of a few hundred rows of a model
    with many fields spent most of its time there.
    """

    __slots__ = ('fields', 'datetimes', 'json', 'not_none')

    def __init__(self, fields: Dict[str, Any]):
        self.fields = fields
        self.datetimes: set = set()
        self.json: Dict[str, Any] = {}
        self.not_none: set = set()  # NULL in these columns means "use the field's default"
        for name, info in fields.items():
            t = _unwrap(info.annotation)
            if t is datetime:
                self.datetimes.add(name)
            elif _is_json_type(t):
                self.json[name] = t
            if not info.is_required() and not _allows_none(info.annotation):
                self.not_none.add(name)


def _row_plan(cls: Any) -> _RowPlan:
    # Kept in the class's own __dict__ (as _odbms_hooks is): one dict lookup per row, a subclass never
    # reads its parent's plan, and a class that refers to itself can still be garbage-collected.
    fields = cls.model_fields
    plan = cls.__dict__.get('_odbms_row_plan')
    if plan is None or plan.fields is not fields:  # model_rebuild() replaces the fields
        plan = _RowPlan(fields)
        type.__setattr__(cls, '_odbms_row_plan', plan)
    return plan


def _run_now_or_schedule(coro):
    """Run a coroutine from sync code, or schedule it (and return the awaitable Task) inside a loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    return asyncio.ensure_future(coro)


# SQL column types per dialect. 'json' covers list/dict/nested models, 'pk' the id column.
_COLUMN_TYPES = {
    # Decimal is TEXT on SQLite: NUMERIC affinity would turn '0.1000000000000000000001' into a lossy REAL.
    # The collation (registered by SQLiteDB) makes =, ORDER BY and unique indexes compare by value; other
    # SQLite clients can't use the column unless they register an ODBMS_DECIMAL collation too.
    'sqlite': {bool: 'BOOLEAN', int: 'INTEGER', float: 'REAL', Decimal: 'TEXT COLLATE ODBMS_DECIMAL',
               datetime: 'TIMESTAMP',
               date: 'DATE', str: 'TEXT', 'json': 'TEXT', 'pk': 'INTEGER PRIMARY KEY AUTOINCREMENT',
               'text_pk': 'TEXT PRIMARY KEY', 'text_id': 'TEXT'},
    'postgresql': {bool: 'BOOLEAN', int: 'BIGINT', float: 'DOUBLE PRECISION', Decimal: 'NUMERIC',
                   datetime: 'TIMESTAMP', date: 'DATE', str: 'TEXT', 'json': 'JSONB',
                   'pk': 'BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY',
                   'text_pk': 'TEXT PRIMARY KEY', 'text_id': 'TEXT'},
    'mysql': {bool: 'BOOLEAN', int: 'BIGINT', float: 'DOUBLE', Decimal: 'DECIMAL(30,10)', datetime: 'DATETIME(6)',
              date: 'DATE', str: 'TEXT', 'json': 'JSON', 'pk': 'BIGINT AUTO_INCREMENT PRIMARY KEY',
              # MySQL can't use TEXT as a key without a prefix length; 64 holds a uuid with room to spare.
              'text_pk': 'VARCHAR(64) PRIMARY KEY', 'text_id': 'VARCHAR(64)'},
}


class ModelMetaclass(type(BaseModel)):
    """Collects odbms Field definitions and turns relationship fields into properties."""

    def __new__(mcs, cls_name: str, bases: tuple, attrs: dict, **kwargs):
        if cls_name == 'Model' and attrs.get('__module__') == __name__:
            return super().__new__(mcs, cls_name, bases, attrs, **kwargs)

        fields: Dict[str, ModelField] = {}
        for base in bases:
            fields.update(getattr(base, '_fields', {}) or {})

        for key, value in list(attrs.items()):
            if isinstance(value, ModelField):
                value.name = key
                fields[key] = value
                if isinstance(value, RelationshipField):
                    attrs[key] = mcs._relationship_property(key, value)
                else:
                    # Leave the default for pydantic; the Field itself is checked by validate_fields() on save.
                    attrs[key] = value.default

        attrs['_fields'] = fields
        cls = super().__new__(mcs, cls_name, bases, attrs, **kwargs)
        _registry[cls_name] = cls
        _registry[f'{cls.__module__}.{cls_name}'] = cls
        return cls

    @staticmethod
    def _relationship_property(name: str, field: RelationshipField) -> property:
        many = isinstance(field, (OneToMany, ManyToMany))

        def getter(self):
            return self.__dict__['_related'].get(name, [] if many else None)

        def setter(self, value):
            self._set_related(name, value)

        return property(getter, setter, doc=f'Related {field.model} (load with fetch_related({name!r}))')


def _names_one_id(where: Dict[str, Any]) -> bool:
    """Whether a filter says which id a record must have (id = x, also inside $and): the id an upsert
    gives the record it creates. 'id > x' or an id inside $or names none."""
    for key, value in where.items():
        if key == '$and' and isinstance(value, (list, tuple)):
            if any(_names_one_id(sub) for sub in value if isinstance(sub, dict)):
                return True
        elif key in ('id', '_id'):
            if isinstance(value, dict) and value and all(str(k).startswith('$') for k in value):
                if value.get('$eq') is not None:
                    return True
            elif value is not None:
                return True
    return False


class PyObjectId(ObjectId):
    """ObjectId type usable in pydantic models (validated, serialised as str)."""

    @classmethod
    def __get_pydantic_core_schema__(cls, _source_type, _handler):
        from pydantic_core import core_schema
        return core_schema.no_info_plain_validator_function(
            cls.validate, serialization=core_schema.to_string_ser_schema())

    @classmethod
    def validate(cls, v, _info=None):
        if isinstance(v, ObjectId):
            return v
        if not ObjectId.is_valid(v):
            raise ValueError("Invalid ObjectId")
        return ObjectId(v)


Hook = Callable[[Any], Any]


class LegacySchemaError(RuntimeError):
    """create_table() found a table or collection left in odbms 0.5's layout (see "Upgrading from 0.5")."""


class Model(BaseModel, metaclass=ModelMetaclass):
    """Base model. Subclass it, annotate fields with normal type hints, then call the async API."""

    model_config = {
        'arbitrary_types_allowed': True,
        'from_attributes': True,
        'validate_by_name': True,
        'validate_by_alias': True,
    }

    id: Annotated[Optional[Union[int, str]], BeforeValidator(_to_str_id)] = Field(alias='_id', default=None)
    created_at: datetime = Field(default_factory=datetime.now)
    updated_at: datetime = Field(default_factory=datetime.now)

    __table_name__: ClassVar[Optional[str]] = None
    TABLE_NAME: ClassVar[Optional[str]] = None
    # int: the database numbers the rows (the default). str: the id is text and new records get a uuid4,
    # so ids made on different machines never collide. Set it before the table is created.
    __id_type__: ClassVar[type] = int
    _fields: ClassVar[Dict[str, ModelField]] = {}

    # Construction ----------------------------------------------------------------
    @staticmethod
    def _parse_datetime(value: Any) -> Optional[datetime]:
        """Parse datetime from ISO text or a few legacy formats."""
        if value is None or isinstance(value, datetime):
            return value
        if not isinstance(value, str):
            return None
        try:
            return datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:
            pass
        for fmt in ("%a %b %d %Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
            try:
                return datetime.strptime(value, fmt)
            except ValueError:
                pass
        return None

    @model_validator(mode='before')
    @classmethod
    def _parse_stored_values(cls, data: Any) -> Any:
        """Accept values as databases return them: datetime text and JSON text."""
        if not isinstance(data, dict):
            return data
        result = dict(data)
        plan = _row_plan(cls)
        datetimes, json_fields = plan.datetimes, plan.json
        for key, value in data.items():
            if not isinstance(value, str):
                continue
            if key in datetimes:
                parsed = cls._parse_datetime(value)
                if parsed is not None:
                    result[key] = parsed
            elif key in json_fields:
                result[key] = cls._decode_json(value, json_fields[key])
        return result

    @staticmethod
    def _decode_json(value: str, annotation: Any = list) -> Any:
        is_list = (get_origin(annotation) or annotation) is list
        if not value:
            return [] if is_list else None  # 0.5 stored an empty list as ''
        try:
            decoded = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            decoded = value
        if is_list and not isinstance(decoded, list):
            # Legacy (0.5) rows stored lists as 'a::b::c'; a single element ('5', 'null', '{}') isn't JSON for a list.
            return value.split('::')
        return decoded

    def __init__(self, **data):
        relations = {k: data.pop(k) for k in list(data) if isinstance(self._fields.get(k), RelationshipField)}
        super().__init__(**data)
        object.__setattr__(self, '_dynamic_fields', {})
        object.__setattr__(self, '_related', {})
        fields = type(self).model_fields
        for key, value in data.items():
            if key not in fields and key != '_id':
                self._dynamic_fields[key] = value
        for name, field in self._fields.items():
            if isinstance(field, RelationshipField):
                key = self._relation_key(name, field)
                value = self._dynamic_fields.get(key)
                if isinstance(field, (OneToMany, ManyToMany)):
                    self._dynamic_fields[key] = self._decode_json(value) if isinstance(value, str) else list(value or [])
                else:
                    self._dynamic_fields[key] = value
        for name, value in relations.items():
            self._set_related(name, value)

    def __setattr__(self, name, value):
        if name in type(self).model_fields:
            super().__setattr__(name, value)
        elif isinstance(self._fields.get(name), RelationshipField):
            self._set_related(name, value)
        elif name.startswith('_'):
            object.__setattr__(self, name, value)
        else:
            self._dynamic_fields[name] = value

    def __getattr__(self, name):
        dynamic = self.__dict__.get('_dynamic_fields')
        if dynamic is not None and name in dynamic:
            return dynamic[name]
        raise AttributeError(f"'{self.__class__.__name__}' object has no attribute '{name}'")

    def model_dump(self, *args, **kwargs) -> Dict[str, Any]:
        """Like BaseModel.model_dump, plus values set for names the model doesn't declare."""
        data = super().model_dump(*args, **kwargs)
        exclude = kwargs.get('exclude') or set()
        data.update({k: v for k, v in self._dynamic_fields.items() if k not in exclude})
        return data

    # Table naming / schema ------------------------------------------------------------
    @classmethod
    def table_name(cls) -> str:
        """Table/collection name: __table_name__ or TABLE_NAME, else the plural snake_case class name."""
        if cls.__table_name__:
            return cls.__table_name__
        if cls.TABLE_NAME:
            return cls.TABLE_NAME
        snake = re.sub(r'(?<!^)(?=[A-Z])', '_', cls.__name__).lower()
        return cast(str, _plural(snake))

    @staticmethod
    def _db():
        if DBMS.Database is None:
            raise RuntimeError("Database not initialized")
        return DBMS.Database

    @staticmethod
    def _relation_key(name: str, field: RelationshipField) -> str:
        return f'{name}_ids' if isinstance(field, (OneToMany, ManyToMany)) else f'{name}_id'

    @staticmethod
    def get_column_type(attr_type: Any, dbms: str = 'sqlite', field: Optional[ModelField] = None) -> str:
        """SQL column type for a Python type annotation."""
        types = _COLUMN_TYPES[dbms]
        if _is_json_type(attr_type):
            return types['json']
        t = _unwrap(attr_type)
        if inspect.isclass(t) and issubclass(t, Enum):
            values = [m.value for m in t]
            t = int if values and all(isinstance(v, int) and not isinstance(v, bool) for v in values) else str
        for py_type in (bool, int, float, Decimal, datetime, date, str):
            if t is py_type:
                if py_type is str and dbms == 'mysql':
                    length = getattr(field, 'max_length', None)
                    if length and length <= 16383:
                        return f'VARCHAR({length})'
                    if field is not None and (field.unique or field.index):
                        return 'VARCHAR(255)'  # MySQL can't index TEXT without a prefix length
                return types[py_type]
        return types[str]

    @classmethod
    def _column_definitions(cls, dbms: str) -> Dict[str, str]:
        db = cls._db()
        columns = {'id': _COLUMN_TYPES[dbms]['text_pk' if cls._text_ids() else 'pk']}
        for name, info in cls.model_fields.items():
            if name != 'id':
                columns[name] = cls.get_column_type(info.annotation, dbms, cls._fields.get(name))
        columns.update(cls._relation_columns(dbms))
        return {db.q(k): v for k, v in columns.items()}

    @classmethod
    def _relation_columns(cls, dbms: str) -> Dict[str, str]:
        """{'author_id': type, 'tag_ids': type, ...}: the columns that hold relationship ids."""
        def column(field: RelationshipField) -> str:
            if isinstance(field, (OneToMany, ManyToMany)):
                return _COLUMN_TYPES[dbms]['json']
            try:
                text = cls._resolve_model(field.model)._text_ids()
            except (ValueError, ImportError, AttributeError):  # not defined yet: assume numbered rows
                text = False
            return _COLUMN_TYPES[dbms]['text_id' if text else int]

        return {cls._relation_key(name, field): column(field)
                for name, field in cls._fields.items() if isinstance(field, RelationshipField)}

    @classmethod
    def _text_ids(cls) -> bool:
        return cls.__id_type__ is str

    @staticmethod
    def _new_id() -> str:
        return str(uuid.uuid4())

    @classmethod
    def create_table(cls):
        """Create the table (or Mongo indexes) for this model. Awaitable inside an event loop."""
        return _run_now_or_schedule(cls.create_table_async())

    @classmethod
    async def create_table_async(cls) -> None:
        """Create the table if missing, add any missing columns, and create declared indexes."""
        db = cls._db()
        table = cls.table_name()
        await cls._refuse_v05_schema(db, table)
        if db.dbms != 'mongodb':
            columns = cls._column_definitions(db.dbms)
            body = ', '.join(f'{k} {v}' for k, v in columns.items())
            await db.query(f'CREATE TABLE IF NOT EXISTS {db.q(table)} ({body})')
            existing = set(await db.columns(table))
            missing = {name: info for name, info in cls.model_fields.items() if name not in existing}
            for name, info in missing.items():
                if info.default_factory is None:
                    await cls._add_column(db, table, name, info)
            await cls._add_factory_columns(db, table, [n for n, i in missing.items() if i.default_factory is not None])
            for key, col_type in cls._relation_columns(db.dbms).items():
                if key not in existing:  # a relationship added after the table was created
                    await db.query(f'ALTER TABLE {db.q(table)} ADD COLUMN {db.q(key)} {col_type}')
            if db.dbms == 'mysql':
                await cls._backfill_pending(db, table)
        for name, field in cls._fields.items():
            if field.unique or field.index:
                key = cls._relation_key(name, field) if isinstance(field, RelationshipField) else name
                # MongoDB counts a null/missing key as a value; let many unset one-to-one ids coexist like SQL NULLs
                extra = {'assigned_only': True} if db.dbms == 'mongodb' and isinstance(field, OneToOne) and field.unique else {}
                await db.create_index(table, key, unique=field.unique, **extra)

    _create_table_async = create_table_async  # backwards compatible name

    @classmethod
    async def _refuse_v05_schema(cls, db, table: str) -> None:
        """Raise instead of silently using a table/collection left in 0.5's layout (see the upgrade guide)."""
        guide = 'See "Upgrading from 0.5" in the README: https://github.com/theonlyamos/odbms#upgrading-from-05'
        old = _plural(cls.__name__.lower())  # 0.5's default name: no snake_case
        if (not (cls.__table_name__ or cls.TABLE_NAME) and old != table
                and not await db.table_exists(table) and await db.table_exists(old)):
            raise LegacySchemaError(f'{cls.__name__} now uses table {table!r}, but its data is in {old!r}, the name '
                                    f'odbms 0.5 used. Rename it, or set __table_name__ = {old!r}. {guide}')
        if db.dbms == 'mongodb':
            return
        cols = await db.columns(table)
        # 0.5 appended created_at, updated_at, id (a TEXT id it never filled in); 0.6 puts its integer id first.
        i = cols.index('id') if 'id' in cols else 0
        if i >= 2 and cols[i - 2:i] == ['created_at', 'updated_at']:
            raise LegacySchemaError(f'Table {table!r} was created by odbms 0.5: its id column is never filled in, '
                                    f'so saves would return no id. Recreate it with an integer id. {guide}')

    @classmethod
    async def _add_column(cls, db, table: str, name: str, info) -> None:
        """Add a column for a field that was added to the model after its table was created.

        Existing rows get the field's default (default_factory fields go through _add_factory_columns).
        A required field with no default can't be filled in, so it's refused while the table has rows
        rather than leaving rows that fail to load. On SQLite/PostgreSQL the column and its backfill
        commit together, so a failed backfill leaves no column and a retry starts over. MySQL commits
        DDL implicitly: see _backfill_pending.
        """
        col_type = cls.get_column_type(info.annotation, db.dbms, cls._fields.get(name))
        nullable = _allows_none(info.annotation)
        default = None if info.is_required() else info.get_default()
        if default is None and not nullable and await db.count(table):
            raise RuntimeError(
                f"Can't add column {name!r} to {table!r}: existing rows have no value for it and the field "
                f"has no default. Give the field a default (or make it Optional), or migrate the data first.")
        async with cls._schema_change(db):
            await db.query(f'ALTER TABLE {db.q(table)} ADD COLUMN {db.q(name)} {col_type}')
            if default is not None:
                await db.update_many(table, {name: None}, cls._prepare_data({name: default}))

    @staticmethod
    def _schema_change(db):
        """A transaction where DDL is transactional (SQLite, PostgreSQL); MySQL commits DDL implicitly."""
        return nullcontext() if db.dbms == 'mysql' else db.transaction()

    @classmethod
    async def _add_factory_columns(cls, db, table: str, names: List[str]) -> None:
        """Add columns for default_factory fields added after the table was created and backfill every row.

        Each row is built as a model without those columns, so pydantic runs each factory once per row
        just as on load (in field order, given the validated values if it takes them).

        SQLite/PostgreSQL: one transaction adds the columns first, which takes the table's write lock,
        and only then reads the rows, so no other writer can commit a row between the read and the
        backfill; a failing factory or UPDATE rolls the columns back too and a retry starts over.
        MySQL commits DDL implicitly, so there the values are computed before any column exists (a
        failing factory leaves no column); rows another writer adds meanwhile, or that a failed or
        interrupted backfill left NULL, are picked up by _backfill_pending.
        """
        if not names:
            return
        # Not SELECT *: asyncpg can't re-plan a cached one inside a transaction after the ALTER.
        columns = [c for c in await db.columns(table) if c not in names]

        async def read():
            return [(row['id'], {n: getattr(inst, n) for n in names})
                    for row in await db.find(table, {}, projection=columns) for inst in [cls._from_db(row)]]

        mysql = db.dbms == 'mysql'
        async with cls._schema_change(db):
            values = await read() if mysql else None
            for name in names:
                col_type = cls.get_column_type(cls.model_fields[name].annotation, db.dbms, cls._fields.get(name))
                await db.query(f'ALTER TABLE {db.q(table)} ADD COLUMN {db.q(name)} {col_type}')
            # ponytail: one UPDATE per existing row; fine for backfills, batch it if tables get huge.
            for row_id, data in (values if mysql else await read()):
                await db.update_one(table, {'id': row_id}, cls._prepare_data(data))

    @classmethod
    async def _backfill_pending(cls, db, table: str) -> None:
        """Fill NULLs left in columns whose field has a default and can't hold None (MySQL only).

        MySQL can't roll a column back with its failed backfill, so create_table() resumes instead:
        a NULL in such a column is a row the backfill didn't reach (it failed or was interrupted, or
        another writer added the row meanwhile). The row gets what loading it would give: the default,
        or the factory's value. Fields that allow None can't be told apart from a pending row: if their
        backfill fails on MySQL, the rows it didn't reach keep NULL.
        ponytail: an unindexed scan for NULLs per create_table(); track finished backfills if it gets slow.
        """
        names = [n for n, i in cls.model_fields.items() if n != 'id' and not _allows_none(i.annotation)
                 and (i.default_factory is not None or (not i.is_required() and i.default is not None))]
        if not names:
            return
        for row in await db.find(table, {'$or': [{n: None} for n in names]}):
            inst = cls._from_db(row)
            for name in names:
                if row.get(name) is None:  # still-NULL only: don't overwrite a value written meanwhile
                    await db.update_one(table, {'id': row['id'], name: None},
                                        cls._prepare_data({name: getattr(inst, name)}))

    @classmethod
    def drop_table(cls):
        """Drop the table/collection. Awaitable inside an event loop."""
        return _run_now_or_schedule(cls.drop_table_async())

    @classmethod
    async def drop_table_async(cls) -> None:
        await cls._db().drop_table(cls.table_name())

    _drop_table_async = drop_table_async

    @classmethod
    async def drop_physical_store_async(cls, store_name: str) -> None:
        """Drop a table or collection by explicit name (the name is validated as an identifier)."""
        if DBMS.Database is None or not store_name:
            return
        await DBMS.Database.drop_table(store_name)

    @classmethod
    def alter_table(cls, changes: Dict[str, Any], drop: Sequence[str] = ()):
        """Add or retype columns ({name: python_type}) and drop the columns listed in drop.

        Columns not mentioned are left alone. Awaitable inside an event loop.
        """
        return _run_now_or_schedule(cls.alter_table_async(changes, drop))

    @classmethod
    async def alter_table_async(cls, changes: Dict[str, Any], drop: Sequence[str] = ()) -> None:
        db = cls._db()
        if db.dbms == 'mongodb':
            return
        table = db.q(cls.table_name())
        existing = set(await db.columns(cls.table_name()))
        for column, py_type in changes.items():
            col_type = cls.get_column_type(py_type, db.dbms, cls._fields.get(column))
            col = db.q(column)
            if column not in existing:
                await db.query(f'ALTER TABLE {table} ADD COLUMN {col} {col_type}')
            elif db.dbms == 'postgresql':
                await db.query(f'ALTER TABLE {table} ALTER COLUMN {col} TYPE {col_type} USING {col}::{col_type}')
            elif db.dbms == 'mysql':
                await db.query(f'ALTER TABLE {table} MODIFY COLUMN {col} {col_type}')
            # SQLite can't change a column's type in place; its dynamic typing makes that rarely necessary.
        for column in drop:
            if column in existing:
                await db.query(f'ALTER TABLE {table} DROP COLUMN {db.q(column)}')

    _alter_table_async = alter_table_async

    # Normalisation between models and databases -----------------------------------
    @classmethod
    def normalise(cls, content: Optional[Dict[str, Any]] = None, optype: str = 'dbresult') -> Dict[str, Any]:
        """Convert between model data and database data.

        optype='params': model-side filter/data -> what the backend expects ('id' <-> '_id', ObjectIds).
        optype='dbresult': a database row/document -> model constructor kwargs.
        """
        if content is None:
            return {}
        db = cls._db()
        content = dict(content)
        if optype == 'dbresult':
            content.pop('_dynamic_fields', None)
            if '_id' in content:
                content['id'] = _to_str_id(content.pop('_id'))
            not_none = _row_plan(cls).not_none
            for key in [k for k, v in content.items() if v is None and k in not_none]:
                del content[key]  # NULL in a column whose field can't hold None -> the field's default
            for name, field in cls._fields.items():
                if isinstance(field, (OneToMany, ManyToMany)):
                    key = cls._relation_key(name, field)
                    if isinstance(content.get(key), str):
                        content[key] = cls._decode_json(content[key])
            return content
        return cls._normalise_params(content, db.dbms == 'mongodb')

    @classmethod
    def _normalise_params(cls, content: Dict[str, Any], mongo: bool) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for key, value in content.items():
            if key in ('$or', '$and', '$nor'):
                out[key] = [cls._normalise_params(c, mongo) for c in value]
                continue
            if key in ('id', '_id'):
                if mongo:
                    # A None id stays in the filter so it matches nothing; inserts drop it (see MongoDB.insert_one).
                    out['_id'] = cls._id_value(value, mongo)
                else:
                    out['id'] = cls._id_value(value, mongo)
                continue
            out[key] = value
        return out

    @classmethod
    def _id_value(cls, value: Any, mongo: bool) -> Any:
        if isinstance(value, dict):
            return {op: ([cls._id_value(v, mongo) for v in arg] if isinstance(arg, (list, tuple)) else
                         cls._id_value(arg, mongo)) for op, arg in value.items()}
        if mongo:
            if cls._text_ids():
                if isinstance(value, ObjectId) or (isinstance(value, int) and not isinstance(value, bool)):
                    value = str(value)  # looked up as its text, as on SQL
                # Marked so the backend keeps it text: 24 hexadecimal characters are not an ObjectId here.
                return TextId(value) if isinstance(value, str) else value
            if isinstance(value, str) and ObjectId.is_valid(value):
                return ObjectId(value)
            return value
        if isinstance(value, ObjectId):
            return str(value)
        if cls._text_ids():
            return value if value is None or isinstance(value, str) else str(value)
        if isinstance(value, str) and value.isdigit():
            return int(value)  # ids from URLs arrive as text; SQL ids created by odbms are integers
        return value

    @classmethod
    def _sort(cls, sort: Sort) -> Sort:
        """Model field names -> stored names in a sort spec ('id' is '_id' on MongoDB)."""
        if cls._db().dbms != 'mongodb':
            return sort
        return [('_id' if field == 'id' else field, direction) for field, direction in normalize_sort(sort)]

    @classmethod
    def _from_db(cls, row: Optional[Dict[str, Any]]) -> Optional[Self]:
        return cls(**cls.normalise(row)) if row else None

    # Validation -------------------------------------------------------------------
    def validate_fields(self) -> None:
        """Run the odbms Field validators (StringField, EmailField, ...) declared on the model."""
        for name, field in self._fields.items():
            if isinstance(field, RelationshipField):
                continue
            try:
                validated = field.validate(getattr(self, name, None))
            except ValueError as exc:
                raise ValueError(f"Validation error for field '{name}': {exc}") from exc
            setattr(self, name, validated)

    def compute_fields(self) -> None:
        for name, field in self._fields.items():
            if isinstance(field, ComputedField):
                setattr(self, name, field.compute(self))

    # Hooks --------------------------------------------------------------------------
    @classmethod
    def _register_hook(cls, kind: str, func: Hook) -> Hook:
        hooks = cls.__dict__.get('_odbms_hooks')
        if hooks is None:
            hooks = {}
            type.__setattr__(cls, '_odbms_hooks', hooks)
        hooks.setdefault(kind, []).append(func)
        return func

    @classmethod
    def before_save(cls, func: Hook) -> Hook:
        """Decorator: run func(instance) before save(). Registered on Model, it applies to every model."""
        return cls._register_hook('before_save', func)

    @classmethod
    def after_save(cls, func: Hook) -> Hook:
        return cls._register_hook('after_save', func)

    @classmethod
    def before_delete(cls, func: Hook) -> Hook:
        return cls._register_hook('before_delete', func)

    @classmethod
    def after_delete(cls, func: Hook) -> Hook:
        return cls._register_hook('after_delete', func)

    async def _run_hooks(self, kind: str) -> None:
        for klass in reversed(type(self).__mro__):
            for hook in klass.__dict__.get('_odbms_hooks', {}).get(kind, []):
                result = hook(self)
                if inspect.isawaitable(result):
                    await result

    # Relationships -------------------------------------------------------------------
    @staticmethod
    def _resolve_model(ref: Union[str, Type['Model']]) -> Type['Model']:
        if inspect.isclass(ref):
            return ref
        if ref in _registry:
            return _registry[ref]
        if '.' in ref:
            module_path, name = ref.rsplit('.', 1)
            return getattr(import_module(module_path), name)
        raise ValueError(f"Unknown model {ref!r}; use the class, its name, or 'module.ClassName'")

    def _set_related(self, name: str, value: Any) -> None:
        field = self._fields[name]
        key = self._relation_key(name, field)
        if isinstance(field, (OneToMany, ManyToMany)):
            if not isinstance(value, (list, tuple)):
                raise ValueError(f"{name} must be a list or tuple")
            self._dynamic_fields[key] = [item.id for item in value]
            self._related[name] = list(value)
        else:
            self._dynamic_fields[key] = value.id if value is not None else None
            self._related[name] = value

    async def fetch_related(self, name: str) -> Any:
        """Load (and cache) a relationship, e.g. await post.fetch_related('author')."""
        field = self._fields.get(name)
        if not isinstance(field, RelationshipField):
            raise ValueError(f"Invalid relationship: {name}")
        await type(self)._eager_load_relationships([self], [name])
        return getattr(self, name)

    @classmethod
    async def get_related(cls, instance_id: Union[str, int], relationship: str) -> Any:
        """Load a relationship for the record with this id."""
        if not isinstance(cls._fields.get(relationship), RelationshipField):
            raise ValueError(f"Invalid relationship: {relationship}")
        instance = await cls.get(instance_id)
        return await instance.fetch_related(relationship) if instance else None

    @classmethod
    async def _eager_load_relationships(cls, instances: Sequence['Model'], relationships: List[str]) -> None:
        """Load relationships for many instances with one query per relationship."""
        if not instances:
            return
        for rel_name in relationships:
            field = cls._fields.get(rel_name)
            if not isinstance(field, RelationshipField):
                raise ValueError(f"Invalid relationship: {rel_name}")
            related_model = cls._resolve_model(field.model)
            key = cls._relation_key(rel_name, field)
            many = isinstance(field, (OneToMany, ManyToMany))
            wanted = []
            for inst in instances:
                ids = inst._dynamic_fields.get(key) if many else [inst._dynamic_fields.get(key)]
                wanted.extend(i for i in (ids or []) if i is not None)
            # Key by the id as stored (what the $in filter matched), so Mongo's 1 and '1' stay apart.
            # The related model's ids, not this one's: a numbered model can point at records with text ids.
            mongo = cls._db().dbms == 'mongodb'
            stored_id = functools.partial(related_model._id_value, mongo=mongo)
            found = {}
            if wanted:
                unique_ids = list(dict.fromkeys(wanted))
                found = {stored_id(r.id): r for r in await related_model.find_many({'id': {'$in': unique_ids}})}
            for inst in instances:
                if many:
                    ids = inst._dynamic_fields.get(key) or []
                    inst._related[rel_name] = [found[stored_id(i)] for i in ids if stored_id(i) in found]
                else:
                    rid = inst._dynamic_fields.get(key)
                    inst._related[rel_name] = found.get(stored_id(rid)) if rid is not None else None

    # Queries -------------------------------------------------------------------------
    @classmethod
    async def get(cls, id: Union[str, int, ObjectId]) -> Optional[Self]:
        """Get a record by id."""
        row = await cls._db().find_one(cls.table_name(), cls.normalise({'id': id}, 'params'))
        return cls._from_db(row)

    @classmethod
    async def find_one(cls, conditions: Optional[Dict[str, Any]] = None, sort: Sort = None) -> Optional[Self]:
        row = await cls._db().find_one(cls.table_name(), cls.normalise(conditions or {}, 'params'),
                                        sort=cls._sort(sort))
        return cls._from_db(row)

    @classmethod
    async def find_many(cls, conditions: Optional[Dict[str, Any]] = None, eager_load: Optional[List[str]] = None,
                        skip: int = 0, limit: Optional[int] = None, sort: Sort = None) -> List[Self]:
        """Find records. conditions use MongoDB-style operators on every database."""
        rows = await cls._db().find(cls.table_name(), cls.normalise(conditions or {}, 'params'),
                                    skip=skip, limit=limit, sort=cls._sort(sort))
        instances = [cls(**cls.normalise(row)) for row in rows]
        if eager_load:
            await cls._eager_load_relationships(instances, eager_load)
        return instances

    @classmethod
    async def find(cls, conditions: Optional[Dict[str, Any]] = None, **kwargs: Any) -> List[Self]:
        """Alias of find_many()."""
        return await cls.find_many(conditions, **kwargs)

    @classmethod
    async def all(cls, **kwargs: Any) -> List[Self]:
        return await cls.find_many(None, **kwargs)

    @classmethod
    async def count(cls, conditions: Optional[Dict[str, Any]] = None) -> int:
        return await cls._db().count(cls.table_name(), cls.normalise(conditions or {}, 'params'))

    @classmethod
    async def sum(cls, column: str, conditions: Optional[Dict[str, Any]] = None) -> Union[int, float]:
        return await cls._db().sum(cls.table_name(), column, cls.normalise(conditions or {}, 'params'))

    # Writes --------------------------------------------------------------------------
    @classmethod
    def _prepare_data(cls, data: Dict[str, Any]) -> Dict[str, Any]:
        """Model-side data dict -> storable values (pydantic models dumped, enums stay as-is)."""
        out = {}
        for key, value in data.items():
            if isinstance(value, BaseModel) and not isinstance(value, Model):
                value = value.model_dump()
            out[key] = value
        return cls.normalise(out, 'params')

    @classmethod
    async def insert(cls, data: Dict[str, Any]) -> Any:
        """Insert a raw dict and return the new id. created_at/updated_at default to now."""
        now = datetime.now()
        data = {'created_at': now, 'updated_at': now, **data}
        if cls._text_ids() and data.get('id') is None and data.get('_id') is None:
            data = {k: v for k, v in data.items() if k != '_id'} | {'id': cls._new_id()}
        return await cls._db().insert_one(cls.table_name(), cls._prepare_data(data))

    @classmethod
    async def insert_many(cls, data: List[Union[Dict[str, Any], 'Model']]) -> List[Self]:
        """Insert many records (dicts or instances) and return them as instances with ids set."""
        instances = [item if isinstance(item, cls) else cls(**item) for item in data]
        for inst in instances:
            inst.compute_fields()
            inst.validate_fields()
            if inst.id is None and cls._text_ids():
                inst.id = cls._new_id()
        rows = [cls._prepare_data(inst.model_dump()) for inst in instances]
        ids = await cls._db().insert_many(cls.table_name(), rows)
        for inst, new_id in zip(instances, ids):
            inst.id = new_id
        return instances

    @classmethod
    async def update_one(cls, conditions: Dict[str, Any], data: Dict[str, Any], upsert: bool = False) -> int:
        """Update the first matching record; returns the number matched (0 or 1). Sets updated_at."""
        return await cls._update(cls._db().update_one, conditions, data, upsert)

    @classmethod
    async def update_many(cls, conditions: Dict[str, Any], data: Dict[str, Any], upsert: bool = False) -> int:
        """Update every matching record; returns the number matched. Sets updated_at."""
        return await cls._update(cls._db().update_many, conditions, data, upsert)

    @classmethod
    async def _update(cls, method, conditions: Dict[str, Any], data: Dict[str, Any], upsert: bool) -> int:
        now = datetime.now()
        table, where = cls.table_name(), cls.normalise(conditions, 'params')
        values = cls._prepare_data({**data, 'updated_at': now})
        if not upsert:
            return await method(table, where, values)
        # One backend call, so the update and the insert can't land on different sides of a transaction
        # ending in between. created_at goes in only if this inserts: an existing row keeps its own.
        on_insert: Dict[str, Any] = {'created_at': now}
        if cls._text_ids() and not _names_one_id(where):
            on_insert['id'] = cls._new_id()  # the filter gives a new record no id, so it needs one
        return await method(table, where, values, upsert=True, on_insert=cls._prepare_data(on_insert))

    @classmethod
    async def delete_many(cls, conditions: Dict[str, Any], cascade: bool = False) -> int:
        """Delete every matching record. cascade=True also deletes relationships marked cascade=True.

        MongoDB has no transaction here: a record updated while the cascade runs is deleted even if it
        no longer matches.
        """
        if cascade:
            async with cls._atomic():
                # Locked as they are selected: a row can't stop matching between this read and its delete.
                instances = await cls._find_locked(conditions)
                for inst in instances:
                    await inst.delete(cascade=True)
            return len(instances)
        return await cls._db().delete_many(cls.table_name(), cls.normalise(conditions, 'params'))

    @classmethod
    def _atomic(cls):
        """A transaction on SQL databases. MongoDB transactions need a replica set, so there it's a no-op."""
        db = cls._db()
        return nullcontext() if db.dbms == 'mongodb' else db.transaction()

    def _require_id(self, action: str) -> None:
        if self.id is None:
            raise ValueError(f"Can't {action} a {type(self).__name__} that has no id (save it first)")

    async def update(self, data: Dict[str, Any]) -> int:
        """Update this record in the database and on the instance."""
        self._require_id('update')
        mongo = self._db().dbms == 'mongodb'
        mine = self._id_value(self.id, mongo)
        for key in ('id', '_id'):
            if key in data:
                # Compare ids as stored: on MongoDB 1 and '1' are different documents.
                theirs = self._id_value(data[key], mongo)
                if type(theirs) is not type(mine) or theirs != mine:
                    raise ValueError(f"Can't change the id of a {type(self).__name__} with update()")
        data = {k: v for k, v in data.items() if k not in ('id', '_id')}
        result = await self.update_one({'id': self.id}, data)
        for key, value in data.items():
            setattr(self, key, value)
        return result

    async def remove(self, conditions: Dict[str, Any]) -> int:
        """Delete the first record matching conditions (legacy helper; prefer delete())."""
        return await self._db().delete_one(self.table_name(), self.normalise(conditions, 'params'))

    async def save(self) -> Self:
        """Insert the record, or update it if it already has an id."""
        await self._run_hooks('before_save')
        self.compute_fields()
        self.validate_fields()
        db = self._db()
        table = self.table_name()
        new = self.id is None
        if new and self._text_ids():
            self.id = self._new_id()
        if not new:
            self.updated_at = datetime.now()
            data = self._prepare_data(self.model_dump())
            where = self.normalise({'id': self.id}, 'params')
            # Pinned (SQL): the UPDATE, fallback INSERT and retry stay in the transaction the save started in.
            with getattr(db, '_pin', nullcontext)():
                if not await db.update_one(table, where, data):  # an explicit id that isn't stored yet
                    try:
                        new_id = await db.insert_one(table, data)
                        if new_id is not None:  # the id as stored: MySQL's AUTO_INCREMENT replaces an explicit 0
                            self.id = new_id
                    except Exception:
                        # A concurrent save inserted the same id first: update that row instead.
                        if not await db.update_one(table, where, data):
                            raise
        else:
            try:
                new_id = await db.insert_one(table, self._prepare_data(self.model_dump()))
            except BaseException:
                if self._text_ids():
                    self.id = None  # nothing was stored: the next save() inserts again
                raise
            self.id = new_id
        await self._run_hooks('after_save')
        return self

    async def delete(self, cascade: bool = False) -> int:
        """Delete this record. cascade=True also deletes relationships marked cascade=True."""
        self._require_id('delete')
        seen = _cascading.get()
        token = _cascading.set(seen := set()) if cascade and seen is None else None
        try:
            if cascade:
                stored_id = self._id_value(self.id, self._db().dbms == 'mongodb')
                key = (self.table_name(), type(stored_id), stored_id)
                if key in seen:  # a relationship cycle led back to a record this cascade is already deleting
                    return 0
                seen.add(key)
            return await self._delete(cascade)
        finally:
            if token is not None:
                _cascading.reset(token)

    async def _delete(self, cascade: bool) -> int:
        await self._run_hooks('before_delete')
        # ponytail: cascades load and delete one related record at a time (hooks run per record);
        # batch per relationship if deep cascades get slow. On SQL a cascade runs in one transaction.
        async with (self._atomic() if cascade else nullcontext()):
            # Follow the relationship ids as stored now, not the ones this instance may hold from an older read.
            stored = await self._locked_self() if cascade else None
            if stored is not None:
                for name, field in self._fields.items():
                    if isinstance(field, RelationshipField) and field.cascade:
                        related = await stored.fetch_related(name)
                        for item in (related if isinstance(related, list) else [related]):
                            if item is not None:
                                await item.delete(cascade=True)
            result = await self._db().delete_one(self.table_name(), self.normalise({'id': self.id}, 'params'))
        await self._run_hooks('after_delete')
        return result

    async def _locked_self(self) -> Optional[Self]:
        """Re-read this record inside the cascade's transaction, locked so nobody reassigns it meanwhile.

        PostgreSQL/MySQL: SELECT ... FOR UPDATE (its rows, not a later plain read, which MySQL would serve
        from an older snapshot). SQLite: the transaction holds the only connection, so a plain read is safe.
        MongoDB has no transaction here: a reassignment racing the cascade can still be missed.
        """
        rows = await self._find_locked({'id': self.id})
        return rows[0] if rows else None

    @classmethod
    async def _find_locked(cls, conditions: Optional[Dict[str, Any]]) -> List[Self]:
        """find_many() for use inside a cascade's transaction: the matching rows come back locked.

        PostgreSQL/MySQL re-check the filter once they hold a row's lock, so a row another transaction
        changed meanwhile is only returned if it still matches.
        """
        db = cls._db()
        if db.dbms not in ('postgresql', 'mysql'):
            return await cls.find_many(conditions)
        where, params = db.where(cls.normalise(conditions or {}, 'params'))
        rows = (await db._execute(f'SELECT * FROM {db.q(cls.table_name())}{where} FOR UPDATE', params)).rows
        return [cls(**cls.normalise(row)) for row in rows]

    # Serialisation -------------------------------------------------------------------
    def json(self, exclude: Optional[Sequence[str]] = None) -> Dict[str, Any]:  # type: ignore[override]
        """JSON-ready dict without 'password' (or anything in exclude); loaded relationships are included.

        Values for names the model doesn't declare (extra columns, extra constructor kwargs) are
        included too, so exclude sensitive ones or declare the fields you expose.
        """
        excluded = {'password', *(exclude or ())}
        data = self.model_dump(mode='json', exclude=excluded)
        if data.get('id') is not None:
            data['id'] = str(data['id'])
        for key, value in list(data.items()):
            if isinstance(value, (datetime, date)):
                data[key] = value.isoformat()
            elif isinstance(value, ObjectId):
                data[key] = str(value)
        for name, field in self._fields.items():
            if isinstance(field, RelationshipField) and name not in excluded:
                related = getattr(self, name)
                if isinstance(related, list):
                    data[name] = [item.json() for item in related]
                else:
                    data[name] = related.json() if related is not None else None
        return data
