# ODBMS

An async ORM/ODM for **SQLite, PostgreSQL, MySQL and MongoDB** built on Pydantic. You write a model and
the same code (filters, sorting, pagination, transactions, relationships) runs on all four.

| Database | Driver | Tested against |
|---|---|---|
| SQLite | `sqlite3` (standard library) | SQLite 3.40 |
| PostgreSQL | `asyncpg` | PostgreSQL 19.0 |
| MySQL | `aiomysql` / `PyMySQL` | MySQL 9.7.4 |
| MongoDB | `pymongo` native asyncio API | MongoDB 8.3.7 (replica set) |

Requires Python 3.11+.

## Installation

```bash
pip install odbms
```

## Quick start

```python
import asyncio
from typing import List, Optional
from odbms import DBMS, Model, EmailField

class User(Model):
    name: str
    email: str = EmailField(unique=True)    # optional validator, checked on save()
    age: Optional[int] = None
    tags: List[str] = []                    # lists, dicts and nested Pydantic models are stored as JSON

async def main():
    await DBMS.initialize_async('postgresql', host='localhost', port=5432,
                                database='mydb', username='user', password='pass')
    await User.create_table_async()         # creates the table (or MongoDB indexes); adds new columns

    user = await User(name='Ama', email='ama@example.com', age=31).save()
    same = await User.get(user.id)
    adults = await User.find({'age': {'$gte': 18}}, sort='-age', limit=20)
    await DBMS.disconnect_async()

asyncio.run(main())
```

`DBMS.initialize(...)` does the same setup without connecting, so it can be called from synchronous code.
Connections then open on first use, in whichever event loop runs the query.

| `dbms` | Connection arguments |
|---|---|
| `'sqlite'` | `database`: file path or `':memory:'` (parent folders are created), plus `busy_timeout` (milliseconds to wait for another connection's lock, default 5000) and `journal_mode` (for example `'WAL'`) |
| `'postgresql'`, `'mysql'` | `host`, `port`, `username`, `password`, `database`, plus `min_size`, `max_size` and `connect_timeout` |
| `'mongodb'` | `host` (or a full `mongodb://` / `mongodb+srv://` URI), `port`, `username`, `password`, `database`, `options={...}` (passed to `AsyncMongoClient`) |

## Models

Fields are ordinary type hints. `id`, `created_at` and `updated_at` are added for you. On SQL databases,
`id` is an auto-increment integer; on MongoDB it is the `_id` ObjectId as a string.

| Python type | SQLite | PostgreSQL | MySQL |
|---|---|---|---|
| `str` | TEXT | TEXT | TEXT (VARCHAR for indexed/`max_length` fields) |
| `int` / `float` / `bool` | INTEGER / REAL / BOOLEAN | BIGINT / DOUBLE PRECISION / BOOLEAN | BIGINT / DOUBLE / BOOLEAN |
| `Decimal` | TEXT (exact) | NUMERIC | DECIMAL(30,10) |
| `datetime` / `date` | TIMESTAMP / DATE (ISO text) | TIMESTAMP / DATE | DATETIME(6) / DATE |
| `list`, `dict`, Pydantic model | TEXT (JSON) | JSONB | JSON |
| `Enum` | its value's type | its value's type | its value's type |

### Text ids

Set `__id_type__ = str` when ids must be made by your app and not handed out by one database, for example when
rows are created on several machines and merged later:

```python
class Note(Model):
    __id_type__ = str            # id TEXT PRIMARY KEY (VARCHAR(64) on MySQL); set it before the table is created
    title: str

note = await Note(title='hi').save()               # note.id is a new uuid4 string
await Note(id='device-a:17', title='mine').save()  # or choose the id yourself
```

`save()`, `insert()`, `insert_many()` and an upsert that creates a record fill in a `uuid4` when no id is given.
Ids are kept as text everywhere (`'0042'` stays `'0042'`), and a relationship that points at such a model stores
its id as text. On MongoDB the uuid string is the document's `_id`. A table already created with a numbered id
isn't converted.

The table name defaults to the plural snake_case class name (`UserProfile` → `user_profiles`). Set
`__table_name__ = '...'` to override it.

### Queries

```python
await User.get(5)                                   # by id ('5' works too)
await User.find_one({'email': 'ama@example.com'})
await User.find({'age': {'$gt': 18, '$lt': 65}}, sort=[('age', -1), 'name'], skip=20, limit=10)
await User.find_many({'$or': [{'age': None}, {'name': {'$in': ['Ama', 'Kofi']}}]}, eager_load=['posts'])
await User.all()
await User.count({'age': {'$gte': 18}})
await User.sum('age', {'tags': {'$ne': None}})
```

Filter operators on every database: `$eq $ne $lt $lte $gt $gte $in $nin $exists $like $ilike $regex $or $and $nor`.
`$like`/`$ilike` use SQL LIKE patterns (`%`, `_`) and become regexes on MongoDB. On SQL, `$exists` means
"is (not) NULL"; MongoDB keeps its native meaning (a stored `null` exists). Sort accepts `'field'`,
`'-field'`, `[('field', 1 | -1 | 'asc' | 'desc')]` or `{'field': -1}`.

### Writes

```python
user = await User(name='Kofi', email='kofi@example.com').save()   # insert; sets user.id
user.age = 26
await user.save()                                                 # update (sets updated_at)
await user.update({'age': 27})
await User.update_one({'email': 'x@example.com'}, {'age': 1}, upsert=True)   # returns matched count
await User.update_many({'age': {'$lt': 18}}, {'tags': ['minor']})
await User.insert_many([{'name': 'A', 'email': 'a@example.com'}, User(name='B', email='b@example.com')])
await user.delete()
await User.delete_many({'age': None})
```

### Transactions

```python
async with DBMS.Database.transaction():   # commit on success, rollback on exception; nesting joins the outer one
    await a.save()
    await b.save()
```

`begin_transaction()`, `commit()` and `rollback()` are also available. MongoDB transactions need a replica set.
On SQLite, the single shared connection means writes from other tasks made during a transaction become part of it.

### Validation fields and hooks

`StringField`, `IntegerField`, `FloatField`, `DecimalField`, `BooleanField`, `DateTimeField`, `EmailField`, `URLField`,
`PhoneField`, `JSONField`, `EnumField`, `ListField`, `PasswordField`, `IPAddressField`, `IDField` and `ComputedField` are
optional field declarations. They run on `save()` and raise `ValueError`. `unique=True` or `index=True` creates an index
in `create_table_async()`.

```python
@User.before_save            # also after_save, before_delete, after_delete; sync or async
async def normalise_email(user):
    user.email = user.email.lower()
```

### Relationships

Declare relationships without a type annotation. `ManyToOne`/`OneToOne` store `<name>_id`, and
`OneToMany`/`ManyToMany` store a list in `<name>_ids`.

```python
from odbms import ManyToOne, ManyToMany

class Post(Model):
    title: str
    author = ManyToOne('User')             # a class, its name, or 'module.ClassName'
    tags = ManyToMany('Tag', cascade=True) # cascade: delete(cascade=True) deletes these too

post = await Post(title='Hi', author=user).save()
post = await Post.get(post.id)
author = await post.fetch_related('author')            # loads and caches post.author
posts = await Post.find_many(eager_load=['author', 'tags'])  # one query per relationship
```

## Low-level API

`DBMS.Database` exposes the same operations on raw tables: `find`, `find_one`, `insert_one`, `insert_many`,
`update_one`, `update_many` (with `upsert`), `delete_one`, `delete_many`, `count`, `sum`, `aggregate` (MongoDB),
`create_index`, `drop_table`, `tables`, `columns` and `table_exists`. `query()` runs raw SQL with the driver's own
placeholders (`?` SQLite, `$1` PostgreSQL, `%s` MySQL) or, on MongoDB, a database command such as `{'ping': 1}`.

### Behaviour that differs by database

- `$regex` uses each database's own engine (POSIX on PostgreSQL, ICU on MySQL, Python `re` on SQLite, PCRE on
  MongoDB), so syntax, case sensitivity and newline handling differ. `$like` ignores case on SQLite (ASCII letters
  only) and with MySQL's default collations, and respects it on PostgreSQL and MongoDB; use `$ilike`
  when you need case-insensitive matching everywhere.
- On SQLite, `$regex` patterns run on the database thread. A pathological pattern from user input can stall every
  query, so pass untrusted text through `re.escape()` or use `$like`.
- PostgreSQL (asyncpg) needs real `datetime`/`date` objects in filters; ISO strings that other backends accept are
  rejected there.
- SQLite runs one transaction at a time: other tasks wait until it commits or rolls back.
- `upsert=True` on SQL databases updates, then inserts if nothing matched. Two concurrent upserts with the same
  filter can both insert unless a unique index backs the filter.
- Values set for names a model doesn't declare are kept, saved and returned by `json()`. Exclude sensitive ones with
  `json(exclude=[...])`, and don't build models straight from untrusted request data on MongoDB, where such values
  are stored as-is.
- SQLite stores timezone-aware datetimes as UTC text (`13:00+02:00` is written as `11:00+00:00`), and datetime
  filters compare aware values by instant whatever offset a row was written with. Naive datetimes are stored and
  compared as they are; a naive value never equals an aware one.
- PostgreSQL `query()` decides between rows and an affected-row count from the server's description of the
  statement, not from its text: `(SELECT 42 AS n)` returns rows, an `UPDATE` whose text merely contains the word
  `RETURNING` returns a count.

### SQLite files opened outside odbms

`Decimal` columns are declared `COLLATE ODBMS_DECIMAL`, a collation odbms registers on its own connection (it
compares `'5'` and `'5.00'` as equal and `'2'` below `'10'`). Any other connection that has to compare or index
those values (restoring a dump made with `.dump`/`iterdump()`, `VACUUM`, `REINDEX`, a query that filters or sorts
on a Decimal column) fails with `no such collation sequence: ODBMS_DECIMAL` until the collation is registered:

```python
import sqlite3
from odbms.orms.sqlitedb import register_extensions

conn = sqlite3.connect('restored.db')
register_extensions(conn)          # ODBMS_DECIMAL collation, plus the REGEXP and ODBMS_TS functions
conn.executescript(open('dump.sql').read())
conn.execute('VACUUM')
```

Where odbms isn't installed, register an equivalent collation yourself:

```python
from decimal import Decimal, InvalidOperation

def odbms_decimal(a: str, b: str) -> int:
    def key(text):
        try:
            d = Decimal(text)
            if d.is_finite():
                return 0, d
        except InvalidOperation:
            pass
        return 1, text             # not a number: after all numbers, in text order
    a, b = key(a), key(b)
    return (a > b) - (a < b)

conn.create_collation('ODBMS_DECIMAL', odbms_decimal)
```

The `sqlite3` command-line shell can't register a Python collation, so do restores and maintenance of such files
from Python (or another host language that registers an `ODBMS_DECIMAL` collation with the same ordering).

### PostgreSQL: privileges, explicit and generated ids

What the connecting role needs on a table, beyond `USAGE` on its schema:

| Operation | Privileges |
|---|---|
| Insert, id generated by the database | `INSERT`, and `SELECT` on the `id` column (the insert ends in `RETURNING id`); `USAGE` on the sequence of a `serial` column (identity columns need none) |
| Insert with an explicit id, or into a table without an `id` column | `INSERT` |
| Insert with an explicit integer id >= 1 into a table whose `id` has a sequence (`serial` / identity) | `INSERT`; `UPDATE`, `DELETE`, `TRUNCATE` or (PostgreSQL 17+) `MAINTAIN` on the table; `SELECT` and `UPDATE` on the sequence |
| `find`, `count`, `sum` | `SELECT` |
| `update_*` / `delete_*` | `UPDATE` / `DELETE`, plus `SELECT` (the filter reads columns; single-row writes also lock the row) |

The third row is the cost of mixing explicit and generated ids. An explicit id doesn't advance the sequence, so
odbms locks the table against other inserts (`LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE`, which `INSERT` alone
doesn't permit), reads the sequence directly and moves it past the new id with `setval()`. Reads aren't blocked.
A role limited to `INSERT` can still use generated ids, or explicit ids on a table whose `id` has no sequence.

Supported contract for mixing the two on one table:

- Sequences with `CACHE 1` (the default, and what `create_table()` makes): after an explicit id is inserted,
  generated ids continue above it, on every connection.
- Sequences with `CACHE` > 1: each connection holds a private block of pre-allocated values that no other session
  can see or discard. odbms drops the block of the connection doing the explicit insert only. If connection A
  has cached 1-5 and has used 1, and connection B inserts id 2 explicitly, A's next generated insert fails with a
  unique violation on 2. On such tables don't mix them: either let the database generate every id, or keep
  explicit ids outside the range the sequence hands out (for example below 1, or above its `MAXVALUE`).
- Calling `nextval()` yourself, outside an insert, isn't held off by the table lock.

## Migrations

```python
from odbms.migrations import MigrationManager

manager = MigrationManager('migrations')
path = manager.create_migration('add users')   # JSON file: fill in "up" and "down" operations
await manager.migrate()                         # apply pending migrations
await manager.rollback(steps=1)
```

Supported operations: `create_table`, `drop_table`, `add_column`, `drop_column`, `create_index`, `custom_sql` and
`mongodb_command`. On SQL databases each migration runs in a transaction. MySQL commits DDL statements immediately,
so on MySQL a failed migration can leave earlier DDL in place. MongoDB migrations run without a transaction
(transactions there need a replica set, and collection and index changes can't join one).

## Console

```bash
odbms sqlite --database app.db
>>> run(db.find('users', {'age': {'$gt': 30}}))
```

## Upgrading from 0.5

From 0.6.2, `create_table()` raises a `RuntimeError` (from 0.6.3 its subclass `odbms.LegacySchemaError`)
pointing here when it finds a table in 0.5's layout or a multi-word model's table under its 0.5 name. (0.6.0 and
0.6.1 used those tables silently: multi-word models read an empty new table and saves returned no id.) Do the
two table steps below before running your app on 0.6.

- Drivers: Motor → PyMongo async, aiopg → asyncpg. Update your installed dependencies.
- SQL tables created by `create_table` now use an auto-increment integer `id`. Tables created by 0.5 had a
  `TEXT` id that inserts never filled in, so recreate each model's table and copy its rows across. Rename any
  multi-word table first (see the table-name item below). For each model:

  ```python
  db, table = DBMS.Database, User.table_name()
  await db.query(f'ALTER TABLE {table} RENAME TO {table}_v05')
  await User.create_table_async()                       # new table with an integer id
  async with db.transaction():
      for row in await db.find(f'{table}_v05'):
          row.pop('id')                                 # or row['id'] = int(row['id']) to keep integer ids
          await User(**User.normalise(row)).save()
  await db.query(f'DROP TABLE {table}_v05')             # once you've checked the copy
  ```

  Back up the database first. The copy goes through the model because 0.5 stored every field as `TEXT`
  (`a::b` lists, ISO datetimes): a plain `INSERT ... SELECT` works on SQLite but PostgreSQL and MySQL reject text
  in the new `JSONB`/`JSON`, timestamp and integer columns. `created_at` and `updated_at` are kept; save hooks
  and validators run on each row. On SQLite, 0.5 left every `id` empty, so rows get new ids (1, 2, 3, ...). On
  PostgreSQL and MySQL the 0.5 `id` column can't be empty, so rows there carry ids your code set. If those are
  integers you want to keep, use the `int(...)` line instead of `pop`; new inserts continue above the highest id.
- Python 3.11 or later is required.
- Dependencies: `motor`, `aiopg`, `python-dotenv` and `pyreadline3` are no longer installed; `pymongo>=4.13`,
  `asyncpg` and `PyMySQL[rsa]` are. Code that imported them through odbms needs its own dependency.
- Backends are instances (`DBMS.Database` is a `SQLiteDB`, `PostgresqlDB`, ... object) instead of classes with
  classmethods, and every method is a coroutine.
- `DBMS.initialize()` only configures the database; connections open on first use. Use
  `await DBMS.initialize_async(...)` to connect immediately and fail fast on a bad server.
- PostgreSQL raw `query()` uses asyncpg's `$1, $2` placeholders instead of `%s`, and returns a list of row
  dicts (or the affected row count) instead of a cursor. On every SQL backend `query()` returns rows for
  statements that produce them and the affected row count otherwise.
- `find()`/`find_one()` take `projection=[...]` instead of `columns=[...]`.
- `QueryBuilder.where()` only accepts the operators in `QueryBuilder.OPERATORS` and raises `ValueError` otherwise.
- Lists are stored as JSON. List values saved by 0.5 as `a::b` text are still read, including single values.
- SQLite stores datetimes as ISO-8601 text with a `T` separator. 0.5 also wrote sqlite3's default
  `YYYY-MM-DD HH:MM:SS` layout in places; datetime filters match rows in either layout.
- `delete()` and `update()` on an instance without an id raise `ValueError` instead of touching another record.
- `find(limit=0)` returns no records on every backend (MongoDB used to treat 0 as "no limit").
- Adding a field to a model adds the column on the next `create_table()` and fills existing rows with the field's
  default. A required field without a default is refused while the table has rows.
- Default table names are now snake_case: 0.5 named `UserProfile`'s table `userprofiles`, 0.6 looks for
  `user_profiles`. Single-word class names (`User` → `users`) are unchanged. For each multi-word model, either
  keep the old table by setting `__table_name__ = 'userprofiles'` on the class, or rename the table once
  (SQL: `ALTER TABLE userprofiles RENAME TO user_profiles;` MongoDB:
  `db.userprofiles.renameCollection('user_profiles')`) before running 0.6.
- SQLite `Decimal` columns are created as `TEXT` so values keep every digit. Columns created by 0.5 as
  `NUMERIC` still round values through a float; recreate those tables to store them exactly.
- `update_*` return the number of *matched* records on every backend.
- `Database.insert_many()` returns the list of new ids instead of a count; use `len(...)` for the count.
- `Database` methods no longer accept arbitrary `**kwargs`. An old call that passed extra keyword arguments now
  raises `TypeError`, so check each call against the signatures in `odbms/database.py`.
- `alter_table()` no longer drops columns you didn't mention; pass `drop=[...]` explicitly.
- `MigrationManager.migrate()` and `rollback()` are now coroutines. The `odbms.migrations.Migration` base class is
  gone; migrations are JSON files only. 0.5's `migrate()` failed before applying anything, so there is no
  migration history to carry over: 0.6 creates the `migrations` table and applies every file as new. If a file
  contains changes you already made by hand, delete it or remove those operations. The `add_column`
  operation now takes the column's type as `column_type`. In 0.5 it shared the `type` key with the operation
  name, so rename it in old files.
- MongoDB `find()` no longer applies a silent limit of 100.
- Removed modules that could not be imported: `odbms.connection_pool`, `odbms.orms.base`, `odbms.mongo_model` and
  `odbms.new_model`.

## Testing

```bash
pip install -e ".[test]"
pytest                                   # SQLite only
docker compose -f docker-compose.test.yml up -d
ODBMS_TEST_POSTGRESQL_URL=postgresql://odbms:secret@localhost:55432/odbms_test \
ODBMS_TEST_MYSQL_URL=mysql://root:secret@localhost:53306/odbms_test \
ODBMS_TEST_MONGODB_URL="mongodb://localhost:57017/odbms_test?directConnection=true" \
pytest                                   # all four databases
```

Without a URL, that database's tests are skipped. Set `ODBMS_TEST_REQUIRE_ALL=1` to make them fail instead.
Each run creates and drops a private database next to the URL's one (`odbms_test_<run id>`), so the URL's user
needs CREATE/DROP DATABASE rights. That's why MySQL uses `root`: the compose file's `odbms` user only has
privileges on `odbms_test` itself.

## License

MIT
