"""MongoDB backend built on PyMongo's native asyncio API (Motor is deprecated)."""
import asyncio
import re
from contextlib import asynccontextmanager
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, List, Optional, Union

from bson import Decimal128, ObjectId
from bson.errors import InvalidId
from pymongo import AsyncMongoClient

from ..database import Conditions, Database, Sort, TextId, Transaction, normalize_sort
from .sql import LoopBoundPool


_NOT_NULL_TYPES = ['double', 'string', 'object', 'array', 'binData', 'objectId', 'bool', 'date', 'regex',
                   'javascript', 'int', 'timestamp', 'long', 'decimal', 'minKey', 'maxKey']


def _like_to_regex(pattern: str) -> str:
    out = []
    for ch in pattern:
        out.append('.*' if ch == '%' else '.' if ch == '_' else re.escape(ch))
    return '^' + ''.join(out) + '$'


def _encode(value: Any) -> Any:
    """Python values BSON can't store natively -> storable equivalents."""
    if isinstance(value, dict):
        return {k: _encode(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_encode(v) for v in value]
    if isinstance(value, Enum):
        return _encode(value.value)
    if isinstance(value, Decimal):
        return Decimal128(value)
    if isinstance(value, date) and not isinstance(value, datetime):
        return datetime(value.year, value.month, value.day)
    return value


def _decode(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _decode(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_decode(v) for v in value]
    if isinstance(value, Decimal128):
        return value.to_decimal()
    return value


def _to_object_id(value: Any) -> Any:
    if isinstance(value, TextId):
        return str(value)  # a text id, whatever it looks like
    if isinstance(value, str):
        try:
            return ObjectId(value)
        except (InvalidId, TypeError):
            return value
    return value


class MongoDB(Database):
    """MongoDB database. Transactions need a replica set or sharded cluster (a MongoDB requirement)."""

    dbms = 'mongodb'

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._client = LoopBoundPool(self._create_client, lambda client: client.close())

    async def _create_client(self) -> AsyncMongoClient:
        c = self.config
        options = dict(c.get('options') or {})
        if c.get('username'):
            options.setdefault('username', c['username'])
            options.setdefault('password', c.get('password'))
        host = c.get('host') or 'localhost'
        if host.startswith(('mongodb://', 'mongodb+srv://')):  # full connection string, e.g. Atlas
            return AsyncMongoClient(host, **options)
        return AsyncMongoClient(host=host, port=int(c.get('port') or 27017), **options)

    async def _db(self):
        client = await self._client.get()
        name = self.config.get('database')
        return client[name] if name else client.get_default_database('runit')  # URI's /db, else 'runit'

    async def _coll(self, table: str):
        return (await self._db())[table]

    @asynccontextmanager
    async def _session(self):
        """The transaction's session (None outside one), held so that its operations, including those of
        child tasks that inherited it, and commit/abort run one at a time (a session isn't concurrency-safe)."""
        tx = self._current_tx()
        if tx is None:
            yield None
            return
        async with tx.lock:
            if not tx.active:
                # Commit/abort ran while this operation waited for the lock. It was issued inside the
                # transaction, so running it now would commit a write the caller expects to be undoable.
                raise RuntimeError(
                    "The transaction this operation started in has ended; it was not run outside that transaction")
            yield tx.conn

    async def connect(self) -> None:
        client = await self._client.get()
        await client.admin.command('ping')

    async def disconnect(self) -> None:
        await self._client.close()

    # Filters -----------------------------------------------------------------------
    def _filter(self, conditions: Conditions) -> Dict[str, Any]:
        """Convert _id strings to ObjectIds and odbms' $like/$ilike extensions to $regex."""
        out: Dict[str, Any] = {}
        for key, value in (conditions or {}).items():
            if key in ('$or', '$and', '$nor'):
                out[key] = [self._filter(c) for c in value]
            elif isinstance(value, dict) and value and all(str(k).startswith('$') for k in value):
                out[key] = self._operators(key, value)
            else:
                out[key] = _to_object_id(value) if key == '_id' else _encode(value)
        return out

    def _operators(self, key: str, ops: Dict[str, Any]) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for op, value in ops.items():
            if op in ('$like', '$ilike'):
                out['$regex'] = _like_to_regex(value)
                if op == '$ilike':
                    out['$options'] = 'i'
            elif op in ('$in', '$nin') and (isinstance(value, (str, bytes, dict)) or not hasattr(value, '__iter__')):
                raise TypeError(f"{op} expects a list of values, got {type(value).__name__}")
            elif key == '_id' and op in ('$in', '$nin'):
                out[op] = [_to_object_id(v) for v in value]
            elif key == '_id':
                out[op] = _to_object_id(value)
            else:
                out[op] = _encode(value)
        return out

    # CRUD --------------------------------------------------------------------------
    async def query(self, query: Any, params: Any = None) -> Any:
        """Run a database command, e.g. await db.query({'ping': 1})."""
        async with self._session() as s:
            return await (await self._db()).command(query, session=s)

    async def find(self, table: str, conditions: Conditions = None, skip: int = 0, limit: Optional[int] = None,
                   sort: Sort = None, projection: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        if limit is not None and int(limit) <= 0:
            return []  # same as SQL's LIMIT 0 (MongoDB itself treats limit 0 as "no limit")
        async with self._session() as s:
            cursor = (await self._coll(table)).find(self._filter(conditions), projection or None, session=s)
            pairs = normalize_sort(sort)
            if pairs:
                cursor = cursor.sort(pairs)
            if skip:
                cursor = cursor.skip(int(skip))
            if limit is not None:
                cursor = cursor.limit(int(limit))
            return [_decode(doc) for doc in await cursor.to_list(None)]

    async def find_one(self, table: str, conditions: Conditions = None, projection: Optional[List[str]] = None,
                       sort: Sort = None) -> Optional[Dict[str, Any]]:
        rows = await self.find(table, conditions, limit=1, sort=sort, projection=projection)
        return rows[0] if rows else None

    async def insert_one(self, table: str, data: Dict[str, Any]) -> Any:
        doc = _encode(dict(data))  # copy: PyMongo adds _id to the dict it is given
        if doc.get('_id') is None:
            doc.pop('_id', None)
        async with self._session() as s:
            result = await (await self._coll(table)).insert_one(doc, session=s)
        return str(result.inserted_id) if isinstance(result.inserted_id, ObjectId) else result.inserted_id

    async def insert_many(self, table: str, data: List[Dict[str, Any]]) -> List[Any]:
        if not data:
            return []
        docs = [_encode({k: v for k, v in d.items() if not (k == '_id' and v is None)}) for d in data]
        async with self._session() as s:
            result = await (await self._coll(table)).insert_many(docs, session=s)
        return [str(i) if isinstance(i, ObjectId) else i for i in result.inserted_ids]

    @staticmethod
    def _set(data: Dict[str, Any], on_insert: Conditions = None) -> Dict[str, Any]:
        data = {k: v for k, v in data.items() if k != '_id'}
        if not data:
            raise ValueError("No data to update")
        update = {'$set': _encode(data)}
        # An _id here is one the caller made for a record the upsert creates (Model does, for text ids).
        extra = {k: v for k, v in (on_insert or {}).items() if k not in data}
        if extra:
            update['$setOnInsert'] = _encode(extra)
        return update

    async def update_one(self, table: str, conditions: Conditions, data: Dict[str, Any], upsert: bool = False,
                         on_insert: Conditions = None) -> int:
        async with self._session() as s:
            result = await (await self._coll(table)).update_one(
                self._filter(conditions), self._set(data, on_insert), upsert=upsert, session=s)
        return result.matched_count

    async def update_many(self, table: str, conditions: Conditions, data: Dict[str, Any], upsert: bool = False,
                          on_insert: Conditions = None) -> int:
        async with self._session() as s:
            result = await (await self._coll(table)).update_many(
                self._filter(conditions), self._set(data, on_insert), upsert=upsert, session=s)
        return result.matched_count

    async def delete_one(self, table: str, conditions: Conditions) -> int:
        async with self._session() as s:
            result = await (await self._coll(table)).delete_one(self._filter(conditions), session=s)
        return result.deleted_count

    async def delete_many(self, table: str, conditions: Conditions) -> int:
        async with self._session() as s:
            result = await (await self._coll(table)).delete_many(self._filter(conditions), session=s)
        return result.deleted_count

    async def count(self, table: str, conditions: Conditions = None) -> int:
        async with self._session() as s:
            return await (await self._coll(table)).count_documents(self._filter(conditions), session=s)

    async def sum(self, table: str, column: str, conditions: Conditions = None) -> Union[int, float]:
        pipeline = [{'$match': self._filter(conditions)}, {'$group': {'_id': None, 'total': {'$sum': f'${column}'}}}]
        rows = await self.aggregate(table, pipeline)
        return rows[0]['total'] if rows else 0

    async def aggregate(self, table: str, pipeline: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        async with self._session() as s:
            cursor = await (await self._coll(table)).aggregate(pipeline, session=s)
            return [_decode(doc) for doc in await cursor.to_list(None)]

    # Schema ------------------------------------------------------------------------
    async def create_index(self, table: str, columns: Union[str, List[str]], unique: bool = False,
                           name: Optional[str] = None, assigned_only: bool = False) -> None:
        """assigned_only: uniqueness applies only to documents where every column is set (not null/missing)."""
        columns = [columns] if isinstance(columns, str) else list(columns)
        name = name or f"{'uq' if unique else 'ix'}_{table}_{'_'.join(columns)}"
        extra = {}
        if assigned_only:
            extra['partialFilterExpression'] = {c: {'$type': _NOT_NULL_TYPES} for c in columns}
        async with self._session() as s:  # inside a transaction it is created (and rolled back) with it
            await (await self._coll(table)).create_index(
                [(c, 1) for c in columns], unique=unique, name=name, session=s, **extra)

    async def drop_table(self, table: str) -> None:
        async with self._session() as s:
            await (await self._coll(table)).drop(session=s)

    async def drop_collection(self, table: str) -> None:
        await self.drop_table(table)

    async def tables(self) -> List[str]:
        if self._current_tx() is not None:
            # The server rejects listCollections on a transaction's session, and listing without the
            # session answers from outside it (missing collections the transaction created).
            raise RuntimeError("MongoDB can't list collections inside a transaction: "
                               "call tables()/table_exists() before it starts or after it ends")
        return await (await self._db()).list_collection_names()

    async def table_exists(self, table: str) -> bool:
        return table in await self.tables()

    # Transactions ------------------------------------------------------------------
    async def begin_transaction(self) -> None:
        if self._current_tx() is not None:
            raise RuntimeError("A transaction is already in progress")
        session = (await self._client.get()).start_session()
        await session.start_transaction()
        self._tx.set(Transaction(session))

    async def commit(self) -> None:
        await self._end(commit=True)

    async def rollback(self) -> None:
        await self._end(commit=False)

    async def _end(self, commit: bool) -> None:
        tx = self._pop_tx()
        # Its own task, shielded: once popped, the session must be settled even if the caller is cancelled.
        # On cancel, wait for it before re-raising: the caller may disconnect next, and closing the client
        # under a commit still in flight loses the write.
        end = asyncio.ensure_future(self._settle(tx, commit))
        try:
            await asyncio.shield(end)
        except asyncio.CancelledError:
            await asyncio.wait([end])
            if not end.cancelled():
                end.exception()  # mark retrieved; the caller sees the cancellation
            raise

    async def _settle(self, tx: Transaction, commit: bool) -> None:
        async with tx.lock:  # in-flight operations of child tasks finish first
            if not tx.active:  # another task that inherited it already ended it
                raise RuntimeError("No transaction in progress")
            tx.active = False
            try:
                await (tx.conn.commit_transaction() if commit else tx.conn.abort_transaction())
            finally:
                await tx.conn.end_session()
