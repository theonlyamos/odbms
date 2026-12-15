import asyncio
from typing import TYPE_CHECKING, Any, Optional, Union

if TYPE_CHECKING:  # imported for real when a backend is chosen (see initialize)
    from .orms.mongodb import MongoDB
    from .orms.mysqldb import MysqlDB
    from .orms.postgresqldb import PostgresqlDB
    from .orms.sqlitedb import SQLiteDB

SUPPORTED = ('sqlite', 'postgresql', 'mysql', 'mongodb')


class DBMS:
    """Holds the active database connection used by every Model."""

    Database: 'Optional[Union[MongoDB, SQLiteDB, PostgresqlDB, MysqlDB]]' = None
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
