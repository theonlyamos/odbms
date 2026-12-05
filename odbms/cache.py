"""Small in-process TTL/LRU cache for query results."""
import hashlib
import inspect
import itertools
import json
import re
import threading
import time
from collections import OrderedDict
from functools import wraps
from typing import Any, Callable, Dict, List, Optional, Tuple

_MISS = object()
_decorations = itertools.count()


class QueryCache:
    """Process-wide singleton: QueryCache() always returns the same cache."""

    _instance: Optional['QueryCache'] = None
    _lock = threading.Lock()

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    instance = super().__new__(cls)
                    # key -> (result, stored_at, ttl, query text, objects kept alive)
                    instance._cache: 'OrderedDict[str, Tuple[Any, float, float, str]]' = OrderedDict()
                    instance._cache_lock = threading.RLock()
                    instance._default_ttl = 300.0
                    instance._max_size = 1000
                    # In-flight reads: token -> [query text, stale]. invalidate()/clear() mark matching reads
                    # stale (same text match as stored entries) so a read that raced a write isn't cached.
                    instance._inflight: Dict[int, list] = {}
                    instance._tokens = itertools.count()
                    cls._instance = instance
        return cls._instance

    @staticmethod
    def _generate_key(query: str, params: Any = ()) -> str:
        # No sort_keys: dict order can matter (sort={'a': 1, 'b': -1} != {'b': -1, 'a': 1}).
        data = f"{query}:{json.dumps(params, default=str)}"
        return hashlib.sha256(data.encode()).hexdigest()

    def _lookup(self, query: str, params: Any = ()) -> Any:
        with self._cache_lock:
            key = self._generate_key(query, params)
            entry = self._cache.get(key)
            if entry is None:
                return _MISS
            result, stored_at, ttl = entry[:3]
            if time.monotonic() - stored_at < ttl:
                self._cache.move_to_end(key)
                return result
            del self._cache[key]
            return _MISS

    def get(self, query: str, params: Any = ()) -> Optional[Any]:
        """Cached result, or None if missing/expired."""
        result = self._lookup(query, params)
        return None if result is _MISS else result

    def set(self, query: str, params: Any, result: Any, ttl: Optional[float] = None, _keep: Any = None) -> None:
        with self._cache_lock:
            key = self._generate_key(query, params)
            self._cache.pop(key, None)
            while len(self._cache) >= self._max_size:
                self._cache.popitem(last=False)
            # _keep: objects the key refers to by id(); holding them stops the id being reused while cached.
            self._cache[key] = (result, time.monotonic(), self._default_ttl if ttl is None else ttl, query, _keep)

    def invalidate(self, table: str) -> int:
        """Drop entries whose query mentions table (as a whole word). Returns how many were dropped."""
        pattern = re.compile(rf'(?<![\w]){re.escape(table)}(?![\w])', re.IGNORECASE)
        with self._cache_lock:
            for read in self._inflight.values():
                if pattern.search(read[0]):
                    read[1] = True
            stale = [k for k, entry in self._cache.items() if pattern.search(entry[3])]
            for key in stale:
                del self._cache[key]
            return len(stale)

    def _begin_read(self, query: str) -> int:
        with self._cache_lock:
            token = next(self._tokens)
            self._inflight[token] = [query, False]
            return token

    def _end_read(self, token: int) -> bool:
        """Forget an in-flight read; True if no invalidate()/clear() touched it meanwhile."""
        with self._cache_lock:
            return not self._inflight.pop(token)[1]

    def clear(self) -> None:
        with self._cache_lock:
            for read in self._inflight.values():
                read[1] = True
            self._cache.clear()

    def configure(self, max_size: Optional[int] = None, default_ttl: Optional[float] = None) -> None:
        with self._cache_lock:
            if max_size is not None:
                self._max_size = max_size
            if default_ttl is not None:
                self._default_ttl = default_ttl

    def get_stats(self) -> Dict[str, Any]:
        with self._cache_lock:
            return {'size': len(self._cache), 'max_size': self._max_size, 'default_ttl': self._default_ttl}


def cached_query(ttl: Optional[float] = None, skip_tables: Optional[List[str]] = None):
    """Cache a function's results by its arguments, sync or async.

    The cache key text is "<function> <table>" where table is the `table` keyword or the first
    string argument after self/cls (passed by position or by name), so QueryCache().invalidate(table)
    clears it. Calls for a table in skip_tables are never cached.
    """
    skip = {t.lower() for t in (skip_tables or [])}

    def decorator(func: Callable) -> Callable:
        cache = QueryCache()
        # Two functions made by one factory share module and qualname; the number keeps their entries apart.
        namespace = f"{func.__module__}.{func.__qualname__}#{next(_decorations)}"

        try:
            signature: Optional[inspect.Signature] = inspect.signature(func)
        except (TypeError, ValueError):  # some builtins have none
            signature = None

        def ordered(args: tuple, kwargs: dict) -> list:
            """Argument values in the function's parameter order, however each one was passed."""
            try:
                bound = signature.bind(*args, **kwargs) if signature else None
            except TypeError:  # wrong arguments: the call itself will raise
                bound = None
            if bound is None:
                return [*args, *kwargs.values()]
            values: list = []
            for name, value in bound.arguments.items():
                kind = signature.parameters[name].kind
                if kind is inspect.Parameter.VAR_POSITIONAL:
                    values.extend(value)
                elif kind is inspect.Parameter.VAR_KEYWORD:
                    values.extend(value.values())
                else:
                    values.append(value)
            return values

        def key_parts(args: tuple, kwargs: dict) -> Tuple[Optional[str], str, Any, list]:
            table = kwargs.get('table')
            if table is None:
                # Same text whether the table/SQL was passed by position or by name (read(sql=...)),
                # so invalidate() finds the entry either way.
                table = next((a for a in ordered(args, kwargs) if isinstance(a, str)), None)
            text = f"{namespace} {table or ''}"
            # Other objects (e.g. self) key by identity; the entry keeps them alive so the id can't be reused.
            plain = (str, int, float, bool, type(None), list, tuple, dict)
            objects = [a for a in args if not isinstance(a, plain)]
            params = [a if isinstance(a, plain) else f'{type(a).__qualname__}@{id(a)}' for a in args]
            return table, text, [params, kwargs], objects

        def store(token, text, params, result, objects):
            with cache._cache_lock:
                if cache._end_read(token):  # else a write invalidated it while we read
                    cache.set(text, params, result, ttl, _keep=objects)

        if inspect.iscoroutinefunction(func):
            @wraps(func)
            async def async_wrapper(*args, **kwargs):
                table, text, params, objects = key_parts(args, kwargs)
                if table and table.lower() in skip:
                    return await func(*args, **kwargs)
                result = cache._lookup(text, params)
                if result is _MISS:
                    token = cache._begin_read(text)
                    try:
                        result = await func(*args, **kwargs)
                    except BaseException:
                        cache._end_read(token)
                        raise
                    store(token, text, params, result, objects)
                return result
            return async_wrapper

        @wraps(func)
        def sync_wrapper(*args, **kwargs):
            table, text, params, objects = key_parts(args, kwargs)
            if table and table.lower() in skip:
                return func(*args, **kwargs)
            result = cache._lookup(text, params)
            if result is _MISS:
                token = cache._begin_read(text)
                try:
                    result = func(*args, **kwargs)
                except BaseException:
                    cache._end_read(token)
                    raise
                store(token, text, params, result, objects)
            return result
        return sync_wrapper

    return decorator
