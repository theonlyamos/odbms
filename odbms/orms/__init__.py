"""The database backends. Each is imported on first use, so a program that uses SQLite doesn't load
the MongoDB, PostgreSQL and MySQL drivers (and the other way round)."""
from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # for type checkers and editors; at run time __getattr__ imports them
    from .mongodb import MongoDB
    from .mysqldb import MysqlDB
    from .postgresqldb import PostgresqlDB
    from .sqlitedb import SQLiteDB

_MODULES = {'MongoDB': 'mongodb', 'MysqlDB': 'mysqldb', 'PostgresqlDB': 'postgresqldb', 'SQLiteDB': 'sqlitedb'}

__all__ = ['MongoDB', 'MysqlDB', 'PostgresqlDB', 'SQLiteDB']


def __getattr__(name: str) -> Any:
    module = _MODULES.get(name)
    if module is None:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
    value = getattr(import_module(f'.{module}', __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
