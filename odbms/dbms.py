import asyncio
from typing import Any, Optional, Union

from .orms.mongodb import MongoDB
from .orms.mysqldb import MysqlDB
from .orms.postgresqldb import PostgresqlDB
from .orms.sqlitedb import SQLiteDB

SUPPORTED = ('sqlite', 'postgresql', 'mysql', 'mongodb')


class DBMS:
    """Holds the active database connection used by every Model."""

    Database: Optional[Union[MongoDB, SQLiteDB, PostgresqlDB, MysqlDB]] = None
    _initialized: bool = False

    @classmethod
    def initialize(cls, dbms: str, host: str = 'localhost', port: Optional[int] = None,
                   username: Optional[str] = None, password: Optional[str] = None,
                   database: str = 'runit', **options: Any) -> None:
        """Configure the database. Safe to call from sync or async code.

        Server connections are opened lazily on first use, inside whichever event loop runs
        the query. Use initialize_async() to connect immediately and fail fast.
        Extra options: min_size, max_size, connect_timeout; for MongoDB, options={...}
        is passed to AsyncMongoClient.
        """
        if dbms == 'sqlite':
            db = SQLiteDB(database=database, **options)
        elif dbms == 'postgresql':
            db = PostgresqlDB(host=host, port=port or 5432, user=username, password=password,
                              database=database, **options)
        elif dbms == 'mysql':
            db = MysqlDB(host=host, port=port or 3306, user=username, password=password,
                         database=database, **options)
        elif dbms == 'mongodb':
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
                               database: str = 'runit', **options: Any) -> None:
        """Configure the database and connect now, raising if the server can't be reached."""
        cls.initialize(dbms, host, port, username, password, database, **options)
        try:
            await cls.Database.connect()
        except BaseException:
            try:
                await cls.Database.disconnect()  # don't leak a half-open client/pool
            finally:
                cls.Database, cls._initialized = None, False
            raise

    @classmethod
    async def disconnect_async(cls) -> None:
        if cls.Database is not None:
            await cls.Database.disconnect()
        cls.Database = None
        cls._initialized = False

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
