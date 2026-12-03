"""QueryCache and @cached_query."""
import time

import pytest

from odbms import QueryCache, cached_query


@pytest.fixture(autouse=True)
def fresh_cache():
    cache = QueryCache()
    cache.clear()
    cache.configure(max_size=1000, default_ttl=300.0)
    yield cache
    cache.clear()


def test_singleton():
    assert QueryCache() is QueryCache()


def test_set_get_and_params(fresh_cache):
    fresh_cache.set('SELECT * FROM users', (1,), ['row'])
    assert fresh_cache.get('SELECT * FROM users', (1,)) == ['row']
    assert fresh_cache.get('SELECT * FROM users', (2,)) is None


def test_ttl_expiry(fresh_cache):
    fresh_cache.set('q', (), 'v', ttl=0.05)
    assert fresh_cache.get('q') == 'v'
    time.sleep(0.06)
    assert fresh_cache.get('q') is None
    fresh_cache.set('zero', (), 'v', ttl=0)
    assert fresh_cache.get('zero') is None


def test_lru_eviction(fresh_cache):
    fresh_cache.configure(max_size=2)
    fresh_cache.set('a', (), 1)
    fresh_cache.set('b', (), 2)
    fresh_cache.get('a')  # a is now most recent
    fresh_cache.set('c', (), 3)
    assert fresh_cache.get('b') is None and fresh_cache.get('a') == 1 and fresh_cache.get('c') == 3
    assert fresh_cache.get_stats()['size'] == 2


def test_invalidate_by_table(fresh_cache):
    fresh_cache.set('SELECT * FROM users WHERE id = ?', (1,), 'u')
    fresh_cache.set('SELECT * FROM user_roles', (), 'r')
    fresh_cache.set('SELECT * FROM posts', (), 'p')
    assert fresh_cache.invalidate('users') == 1
    assert fresh_cache.get('SELECT * FROM users WHERE id = ?', (1,)) is None
    assert fresh_cache.get('SELECT * FROM user_roles') == 'r'
    assert fresh_cache.get('SELECT * FROM posts') == 'p'


def test_cached_query_sync(fresh_cache):
    calls = []

    @cached_query(ttl=60)
    def lookup(table, key):
        calls.append(key)
        return f'{table}:{key}'

    assert lookup('users', 1) == 'users:1'
    assert lookup('users', 1) == 'users:1'
    assert lookup('users', 2) == 'users:2'
    assert calls == [1, 2]
    fresh_cache.invalidate('users')
    lookup('users', 1)
    assert calls == [1, 2, 1]


async def test_cached_query_async_caches_none_and_skips_tables(fresh_cache):
    calls = []

    @cached_query(skip_tables=['live'])
    async def fetch(table, key=None):
        calls.append(table)
        return None

    assert await fetch('users') is None
    assert await fetch('users') is None
    await fetch('live')
    await fetch('live')
    assert calls == ['users', 'live', 'live']


async def test_cached_query_on_methods_is_per_instance(fresh_cache):
    class Repo:
        def __init__(self, n):
            self.n = n

        @cached_query()
        async def get(self, table):
            return self.n

    one, two = Repo(1), Repo(2)
    assert await one.get('t') == 1
    assert await two.get('t') == 2


async def test_cached_query_entry_keeps_its_object_alive(fresh_cache):
    """A garbage-collected instance's id can be reused; its cache entry must not answer for a new object."""
    import gc

    class Repo:
        def __init__(self, n):
            self.n = n

        @cached_query()
        async def get(self, table):
            return self.n

    for n in range(20):
        assert await Repo(n).get('t') == n
        gc.collect()
