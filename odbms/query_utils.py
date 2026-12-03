"""
SQL utilities for safe identifier handling and query building.
"""
import re
from typing import List, Optional, Dict, Any, Tuple


class SQLIdentifier:
    """Safe SQL identifier handling with proper escaping."""
    
    @staticmethod
    def quote_identifier(identifier: str, dbms: str = 'postgresql') -> str:
        """
        Safely quote a SQL identifier (table name, column name).
        
        Args:
            identifier: The identifier to quote
            dbms: Database type ('postgresql', 'mysql', 'sqlite')
            
        Returns:
            Quoted identifier safe for SQL interpolation
        """
        if not identifier:
            raise ValueError("Identifier cannot be empty")
        
        identifier = str(identifier).strip()
        
        if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', identifier):
            raise ValueError(f"Invalid identifier format: {identifier}")
        
        if dbms == 'postgresql':
            return f'"{identifier.replace(chr(34), chr(34)+chr(34))}"'
        elif dbms == 'mysql':
            return f'`{identifier.replace(chr(96), chr(96)+chr(96))}`'
        elif dbms == 'sqlite':
            return f'"{identifier.replace(chr(34), chr(34)+chr(34))}"'
        else:
            return f'"{identifier}"'
    
    @staticmethod
    def quote_identifiers(identifiers: List[str], dbms: str = 'postgresql') -> str:
        """Quote multiple identifiers and join with comma."""
        return ', '.join(SQLIdentifier.quote_identifier(i, dbms) for i in identifiers)

class QueryBuilder:
    """Fluent builder for parameterised SQL. Placeholders match the dialect's driver:
    `?` for sqlite, `%s` for mysql, `$1, $2...` for postgresql (asyncpg)."""

    OPERATORS = {'=', '!=', '<>', '<', '<=', '>', '>=', 'LIKE', 'NOT LIKE', 'ILIKE', 'IS', 'IS NOT'}

    def __init__(self, table: str, dbms: str = 'postgresql'):
        self._table = table
        self._dbms = dbms
        self._columns: List[str] = ['*']
        self._where: List[str] = []
        self._params: List[Any] = []
        self._order_by: List[str] = []
        self._limit: Optional[int] = None
        self._offset: Optional[int] = None

    @staticmethod
    def placeholders(sql: str, dbms: str) -> str:
        """Convert %s markers to the dialect's placeholder style."""
        if dbms == 'sqlite':
            return sql.replace('%s', '?')
        if dbms == 'postgresql':
            counter = iter(range(1, 1_000_000))
            return re.sub(r'%s', lambda _: f'${next(counter)}', sql)
        return sql

    def select(self, *columns: str) -> 'QueryBuilder':
        if columns:
            self._columns = list(columns)
        return self

    def where(self, column: str, operator: str = '=', value: Any = None) -> 'QueryBuilder':
        operator = operator.upper().strip()
        if operator not in self.OPERATORS:
            raise ValueError(f"Unsupported operator: {operator}")
        quoted = SQLIdentifier.quote_identifier(column, self._dbms)
        if value is None and operator in ('=', 'IS'):
            self._where.append(f"{quoted} IS NULL")
        elif value is None and operator in ('!=', '<>', 'IS NOT'):
            self._where.append(f"{quoted} IS NOT NULL")
        else:
            self._where.append(f"{quoted} {operator} %s")
            self._params.append(value)
        return self

    def where_in(self, column: str, values: List[Any]) -> 'QueryBuilder':
        quoted = SQLIdentifier.quote_identifier(column, self._dbms)
        if not values:
            self._where.append('1=0')
            return self
        self._where.append(f"{quoted} IN ({', '.join(['%s'] * len(values))})")
        self._params.extend(values)
        return self

    def order_by(self, column: str, direction: str = 'ASC') -> 'QueryBuilder':
        direction = direction.upper()
        if direction not in ('ASC', 'DESC'):
            raise ValueError("Direction must be ASC or DESC")
        self._order_by.append(f"{SQLIdentifier.quote_identifier(column, self._dbms)} {direction}")
        return self

    def limit(self, limit: int) -> 'QueryBuilder':
        self._limit = int(limit)
        return self

    def offset(self, offset: int) -> 'QueryBuilder':
        self._offset = int(offset)
        return self

    def build_select(self) -> Tuple[str, tuple]:
        table = SQLIdentifier.quote_identifier(self._table, self._dbms)
        columns = SQLIdentifier.quote_identifiers(self._columns, self._dbms) if self._columns != ['*'] else '*'
        sql = f"SELECT {columns} FROM {table}"
        if self._where:
            sql += f" WHERE {' AND '.join(self._where)}"
        if self._order_by:
            sql += f" ORDER BY {', '.join(self._order_by)}"
        if self._limit is not None:
            sql += f" LIMIT {self._limit}"
        if self._offset is not None:
            if self._limit is None and self._dbms == 'sqlite':
                sql += " LIMIT -1"
            elif self._limit is None and self._dbms == 'mysql':
                sql += " LIMIT 18446744073709551615"
            sql += f" OFFSET {self._offset}"
        return self.placeholders(sql, self._dbms), tuple(self._params)

    @staticmethod
    def _conditions(conditions: Dict[str, Any], dbms: str) -> Tuple[str, List[Any]]:
        parts, params = [], []
        for key, value in conditions.items():
            quoted = SQLIdentifier.quote_identifier(key, dbms)
            if value is None:
                parts.append(f"{quoted} IS NULL")
            else:
                parts.append(f"{quoted} = %s")
                params.append(value)
        return (f" WHERE {' AND '.join(parts)}" if parts else ''), params

    @staticmethod
    def build_insert(table: str, data: Dict[str, Any], dbms: str = 'postgresql') -> Tuple[str, tuple]:
        if not data:
            raise ValueError("No data to insert")
        quoted_table = SQLIdentifier.quote_identifier(table, dbms)
        columns = SQLIdentifier.quote_identifiers(list(data.keys()), dbms)
        sql = f"INSERT INTO {quoted_table} ({columns}) VALUES ({', '.join(['%s'] * len(data))})"
        return QueryBuilder.placeholders(sql, dbms), tuple(data.values())

    @staticmethod
    def build_update(table: str, data: Dict[str, Any], conditions: Dict[str, Any],
                     dbms: str = 'postgresql') -> Tuple[str, tuple]:
        if not data:
            raise ValueError("No data to update")
        quoted_table = SQLIdentifier.quote_identifier(table, dbms)
        set_clause = ', '.join(f"{SQLIdentifier.quote_identifier(k, dbms)} = %s" for k in data)
        where, where_params = QueryBuilder._conditions(conditions, dbms)
        sql = f"UPDATE {quoted_table} SET {set_clause}{where}"
        return QueryBuilder.placeholders(sql, dbms), tuple(list(data.values()) + where_params)

    @staticmethod
    def build_delete(table: str, conditions: Dict[str, Any], dbms: str = 'postgresql') -> Tuple[str, tuple]:
        quoted_table = SQLIdentifier.quote_identifier(table, dbms)
        where, params = QueryBuilder._conditions(conditions, dbms)
        return QueryBuilder.placeholders(f"DELETE FROM {quoted_table}{where}", dbms), tuple(params)
