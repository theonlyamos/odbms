import asyncio
from typing import Any, Optional

# The backends (MongoDB, SQLiteDB, PostgresqlDB, MysqlDB) are imported when one is chosen (see
# initialize). Each is a Database, so the annotation names that and typing.get_type_hints(DBMS) works.
from .database import Database as _Database

SUPPORTED = ('sqlite', 'postgresql', 'mysql', 'mongodb')


def __getattr__(name: str) -> Any:
    # Until 0.6.3 the backends were importable from here (from odbms.dbms import SQLiteDB). They are still,
    # but now each is imported on first use, so importing odbms stays fast.
    from . import orms
    if name in orms.__all__:
        return getattr(orms, name)
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


class DBMS:
    """Holds the active database connection used by every Model."""

    Database: Optional[_Database] = None
    _initialized: bool = False

    @classmethod
    def initialize(cls, dbms: str, host: str = 'localhost', port: Optional[int] = None,
                   username: Optional[str] = None, password: Optional[str] = None,
                   database: Optional[str] = None, **options: Any) -> None:
        """Configure the database. Safe to call from sync or async code.

        database defaults to 'runit' (for MongoDB: the connection string's database, else 'runit').

        Server connections are opened lazily on first use, inside whichever event loop runs
        the query. Use initialize_async() to connect immediately and fail fast.
        Extra options: min_size, max_size, connect_timeout; for SQLite, busy_timeout (milliseconds) and
        journal_mode (e.g. 'WAL'); for MongoDB, options={...}
        is passed to AsyncMongoClient.
        """
        if dbms != 'mongodb':
            database = database or 'runit'
        # Each backend is imported when it is chosen: its driver (pymongo, asyncpg, aiomysql) takes a
        # while to load, and a program uses one of them.
        if dbms == 'sqlite':
            from .orms.sqlitedb import SQLiteDB
            db = SQLiteDB(database=database, **options)
        elif dbms == 'postgresql':
            from .orms.postgresqldb import PostgresqlDB
            db = PostgresqlDB(host=host, port=port or 5432, user=username, password=password,
                              database=database, **options)
        elif dbms == 'mysql':
            from .orms.mysqldb import MysqlDB
            db = MysqlDB(host=host, port=port or 3306, user=username, password=password,
                         database=database, **options)
        elif dbms == 'mongodb':
            from .orms.mongodb import MongoDB
            db = MongoDB(host=host, port=port or 27017, username=username, password=password,
                         database=database, **options)
        else:
            raise ValueError(f"Unsupported database type: {dbms!r}. Use one of {', '.join(SUPPORTED)}")
        old, cls.Database = cls.Database, db
        if old is not None:
            cls._close_later(old)
        cls._initialized = True

    @classmethod
    async def initialize_async(cls, dbms: str, host: str = 'localhost', port: Optional[int] = None,
                               username: Optional[str] = None, password: Optional[str] = None,
                               database: Optional[str] = None, **options: Any) -> None:
        """Configure the database and connect now, raising if the server can't be reached."""
        cls.initialize(dbms, host, port, username, password, database, **options)
        db = cls.Database
        try:
            await db.connect()
        except BaseException:
            try:
                await db.disconnect()  # don't leak a half-open client/pool
            finally:
                if cls.Database is db:  # a newer initialize() may have replaced it meanwhile
                    cls.Database, cls._initialized = None, False
            raise

    @classmethod
    async def disconnect_async(cls) -> None:
        db = cls.Database
        if db is not None:
            await db.disconnect()
        if cls.Database is db:  # an initialize() while it closed installed a newer database: keep that
            cls.Database, cls._initialized = None, False

    @classmethod
    def disconnect(cls) -> None:
        """Sync disconnect. Inside a running event loop, await disconnect_async() instead."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            asyncio.run(cls.disconnect_async())
            return
        raise RuntimeError("DBMS.disconnect() called inside an event loop; use 'await DBMS.disconnect_async()'")

    _closing: set = set()

    @classmethod
    def _close_later(cls, old: Any) -> None:
        """Close a replaced database: now from sync code, as a task inside a running loop."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            asyncio.run(old.disconnect())
            return
        task = asyncio.ensure_future(old.disconnect())
        cls._closing.add(task)  # keep a reference until it finishes
        task.add_done_callback(cls._closing.discard)

    @classmethod
    def is_connected(cls) -> bool:
        return cls._initialized and cls.Database is not None
