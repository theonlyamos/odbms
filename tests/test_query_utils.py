"""SQL identifier quoting, the query builder and sort/filter helpers."""
import pytest

from odbms import QueryBuilder, SQLIdentifier
from odbms.database import normalize_sort
from odbms.orms.mongodb import _like_to_regex


@pytest.mark.parametrize('dbms,expected', [('postgresql', '"users"'), ('sqlite', '"users"'), ('mysql', '`users`')])
def test_quote_identifier(dbms, expected):
    assert SQLIdentifier.quote_identifier('users', dbms) == expected
    assert SQLIdentifier.quote_identifiers(['a', 'b'], dbms).count(expected[0]) == 4


@pytest.mark.parametrize('bad', ['', 'a b', 'a;b', '1abc', 'a"b', 'a`b', "a'b", 'users--'])
def test_quote_identifier_rejects_unsafe_names(bad):
    with pytest.raises(ValueError):
        SQLIdentifier.quote_identifier(bad)


def test_select_builder_per_dialect():
    def build(dbms):
        return (QueryBuilder('users', dbms).select('id', 'name').where('age', '>=', 18).where('name', '=', None)
                .where_in('role', ['a', 'b']).order_by('name').order_by('id', 'desc').limit(10).offset(5)
                .build_select())

    sql, params = build('postgresql')
    assert sql == ('SELECT "id", "name" FROM "users" WHERE "age" >= $1 AND "name" IS NULL AND "role" IN ($2, $3) '
                   'ORDER BY "name" ASC, "id" DESC LIMIT 10 OFFSET 5')
    assert params == (18, 'a', 'b')
    assert '?' in build('sqlite')[0] and '%s' in build('mysql')[0] and '`users`' in build('mysql')[0]


def test_select_builder_validation():
    with pytest.raises(ValueError):
        QueryBuilder('t').where('a', '; DROP TABLE t', 1)
    with pytest.raises(ValueError):
        QueryBuilder('t').order_by('a', 'sideways')
    assert QueryBuilder('t', 'sqlite').where_in('a', []).build_select()[0].endswith('WHERE 1=0')
    assert QueryBuilder('t', 'sqlite').offset(3).build_select()[0].endswith('LIMIT -1 OFFSET 3')


def test_insert_update_delete_builders():
    assert QueryBuilder.build_insert('t', {'a': 1, 'b': 2}, 'sqlite') == ('INSERT INTO "t" ("a", "b") VALUES (?, ?)', (1, 2))
    assert QueryBuilder.build_update('t', {'a': 1}, {'id': 5}, 'postgresql') == (
        'UPDATE "t" SET "a" = $1 WHERE "id" = $2', (1, 5))
    assert QueryBuilder.build_delete('t', {'id': 5, 'x': None}, 'mysql') == (
        'DELETE FROM `t` WHERE `id` = %s AND `x` IS NULL', (5,))
    with pytest.raises(ValueError):
        QueryBuilder.build_insert('t', {})
    with pytest.raises(ValueError):
        QueryBuilder.build_update('t', {}, {})


def test_builders_run_on_sqlite():
    import sqlite3
    from contextlib import closing
    with closing(sqlite3.connect(':memory:')) as conn:
        conn.execute('CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)')
        conn.execute(*QueryBuilder.build_insert('t', {'a': 1}, 'sqlite'))
        conn.execute(*QueryBuilder.build_update('t', {'a': 2}, {'id': 1}, 'sqlite'))
        assert conn.execute(*QueryBuilder('t', 'sqlite').where('a', '=', 2).build_select()).fetchall() == [(1, 2)]
        conn.execute(*QueryBuilder.build_delete('t', {'id': 1}, 'sqlite'))
        assert conn.execute('SELECT COUNT(*) FROM t').fetchone() == (0,)


@pytest.mark.parametrize('sort,expected', [
    (None, []), ('name', [('name', 1)]), ('-name', [('name', -1)]), (['a', '-b'], [('a', 1), ('b', -1)]),
    ([('a', 'desc'), ('b', 'ASC')], [('a', -1), ('b', 1)]), ({'a': -1}, [('a', -1)]), ([('a', 1)], [('a', 1)]),
])
def test_normalize_sort(sort, expected):
    assert normalize_sort(sort) == expected


def test_normalize_sort_rejects_bad_direction():
    with pytest.raises(ValueError):
        normalize_sort([('a', 'up')])


def test_like_to_regex():
    assert _like_to_regex('a%b_c.') == '^a.*b.c\\.$'
