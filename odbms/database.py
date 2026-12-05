"""Abstract database interface shared by every backend."""
import asyncio
import contextvars
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

Conditions = Optional[Dict[str, Any]]
Sort = Union[None, str, Sequence[Union[str, Tuple[str, Any]]], Dict[str, Any]]



class TextId(str):
    """An id that is text and stays text. MongoDB turns a 24-character hexadecimal string in an _id filter
    into an ObjectId; a model with text ids wraps its ids in this so they are looked up as stored."""

    __slots__ = ()


def normalize_sort(sort: Sort) -> List[Tuple[str, int]]:
    """Turn the accepted sort shapes into [(field, 1|-1), ...].

    Accepts 'field', '-field', ['a', '-b'], [('a', 1), ('b', 'desc')] or {'a': 1, 'b': -1}.
    """
    if not sort:
        return []
    if isinstance(sort, str):
        sort = [sort]
    elif isinstance(sort, dict):
        sort = list(sort.items())
    result = []
    for item in sort:
        if isinstance(item, str):
            field, direction = (item[1:], -1) if item.startswith('-') else (item, 1)
        else:
            field, direction = item
            if isinstance(direction, str):
                if direction.lower() not in ('asc', 'desc'):
                    raise ValueError(f"Sort direction must be 'asc' or 'desc', got {direction!r}")
                direction = 1 if direction.lower() == 'asc' else -1
            direction = 1 if int(direction) >= 0 else -1
        result.append((field, direction))
    return result


class Database:
    """Base class for database implementations.

    Every method is a coroutine. Conditions use MongoDB-style filters on every backend:
    {'age': 30}, {'age': {'$gte': 18}}, {'$or': [{...}, {...}]}.
    """

    dbms: str = ''

    def __init__(self, **kwargs):
        self.config = kwargs
        # Holds the active transaction for the current task (see begin_transaction()).
        self._tx: contextvars.ContextVar = contextvars.ContextVar(f'odbms_tx_{id(self)}', default=None)

    async def connect(self) -> None:
        raise NotImplementedError

    async def disconnect(self) -> None:
        raise NotImplementedError

    async def query(self, query: Any, params: Any = None) -> Any:
        """Run a raw query (SQL text for SQL backends)."""
        raise NotImplementedError

    async def find_one(self, table: str, conditions: Conditions = None, projection: Optional[List[str]] = None,
                       sort: Sort = None) -> Optional[Dict[str, Any]]:
        raise NotImplementedError

    async def find(self, table: str, conditions: Conditions = None, skip: int = 0, limit: Optional[int] = None,
                   sort: Sort = None, projection: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        raise NotImplementedError

    async def insert_one(self, table: str, data: Dict[str, Any]) -> Any:
        """Insert a record and return its id."""
        raise NotImplementedError

    async def insert_many(self, table: str, data: List[Dict[str, Any]]) -> List[Any]:
        """Insert records and return their ids, in order."""
        raise NotImplementedError

    async def update_one(self, table: str, conditions: Conditions, data: Dict[str, Any], upsert: bool = False,
                         on_insert: Conditions = None) -> int:
        """Update the first matching record. Returns the number of matched records (0 or 1).

        on_insert: extra fields written only when upsert inserts a new record (like MongoDB's $setOnInsert).
        """
        raise NotImplementedError

    async def update_many(self, table: str, conditions: Conditions, data: Dict[str, Any], upsert: bool = False,
                          on_insert: Conditions = None) -> int:
        """Update every matching record. Returns the number of matched records. on_insert: see update_one()."""
        raise NotImplementedError

    async def delete_one(self, table: str, conditions: Conditions) -> int:
        raise NotImplementedError

    async def delete_many(self, table: str, conditions: Conditions) -> int:
        raise NotImplementedError

    async def count(self, table: str, conditions: Conditions = None) -> int:
        raise NotImplementedError

    async def sum(self, table: str, column: str, conditions: Conditions = None) -> Union[int, float]:
        raise NotImplementedError

    async def aggregate(self, table: str, pipeline: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        raise NotImplementedError(f"aggregate() is only supported on MongoDB, not {self.dbms}")

    async def create_index(self, table: str, columns: Union[str, List[str]], unique: bool = False,
                           name: Optional[str] = None) -> None:
        raise NotImplementedError

    async def drop_table(self, table: str) -> None:
        raise NotImplementedError

    async def table_exists(self, table: str) -> bool:
        raise NotImplementedError

    # Transactions -----------------------------------------------------------------
    async def begin_transaction(self) -> None:
        raise NotImplementedError

    async def commit(self) -> None:
        raise NotImplementedError

    async def rollback(self) -> None:
        raise NotImplementedError

    @asynccontextmanager
    async def transaction(self):
        """Run the enclosed operations atomically: commit on success, roll back on error.

        Nested use joins the outer transaction.
        """
        if self._current_tx() is not None:
            yield
            return
        await self.begin_transaction()
        try:
            yield
        except BaseException:
            await self.rollback()
            raise
        else:
            await self.commit()

    def _current_tx(self) -> Optional['Transaction']:
        """The transaction this task runs in, if it is still open.

        Tasks created inside a transaction inherit it through the ContextVar; once it commits or
        rolls back it is marked inactive, so a task that outlives it runs as if there were none.
        """
        tx = self._tx.get()
        return tx if tx is not None and tx.active else None

    def _pop_tx(self) -> 'Transaction':
        tx = self._current_tx()
        if tx is None:
            raise RuntimeError("No transaction in progress")
        self._tx.set(None)
        return tx


class Transaction:
    """State shared by a transaction's task and every task it spawned (see Database._current_tx)."""

    def __init__(self, conn: Any, cm: Any = None):
        self.conn = conn  # driver connection, or the MongoDB session
        self.cm = cm  # context manager holding the connection until the transaction ends
        self.lock = asyncio.Lock()  # one statement at a time; commit/rollback wait for it too
        self.active = True
