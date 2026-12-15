"""The database backends. Each is imported on first use, so a program that uses SQLite doesn't load
the MongoDB, PostgreSQL and MySQL drivers (and the other way round)."""
from importlib import import_module
from typing import Any

_MODULES = {'MongoDB': 'mongodb', 'MysqlDB': 'mysqldb', 'PostgresqlDB': 'postgresqldb', 'SQLiteDB': 'sqlitedb'}

__all__ = ['MongoDB', 'MysqlDB', 'PostgresqlDB', 'SQLiteDB']


def __getattr__(name: str) -> Any:
    module = _MODULES.get(name)
    if module is None:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
    value = getattr(import_module(f'.{module}', __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list:
    return sorted(set(globals()) | set(__all__))
