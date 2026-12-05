"""JSON-file migrations that run on every supported database.

A migration file looks like:
{"version": "20250101120000", "description": "add users",
 "up":   {"operations": [{"type": "create_table", "table": "users",
                          "columns": [{"name": "id", "type": "INTEGER PRIMARY KEY"}]}]},
 "down": {"operations": [{"type": "drop_table", "table": "users"}]}}

Operation types: create_table, drop_table, add_column ({"table", "column", "column_type"}),
drop_column, create_index ({"table", "columns", "unique"}),
custom_sql (SQL only) and mongodb_command (MongoDB only).
"""
import json
import os
import re
from contextlib import nullcontext
from datetime import datetime
from typing import Any, Dict, List, Optional

from .dbms import DBMS

MIGRATIONS_TABLE = 'migrations'


class MigrationManager:
    """Creates, applies and rolls back migration files in migrations_dir."""

    def __init__(self, migrations_dir: str = "migrations"):
        self.migrations_dir = migrations_dir
        os.makedirs(self.migrations_dir, exist_ok=True)

    @staticmethod
    def _db():
        if DBMS.Database is None:
            raise RuntimeError("Database not initialized")
        return DBMS.Database

    def create_migration(self, description: str) -> str:
        """Write an empty migration file and return its path."""
        version = datetime.now().strftime('%Y%m%d%H%M%S%f')
        slug = re.sub(r'[^a-z0-9]+', '_', description.lower()).strip('_')
        path = os.path.join(self.migrations_dir, f"{version}_{slug}.json")
        template = {"version": version, "description": description,
                    "up": {"operations": []}, "down": {"operations": []}}
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(template, f, indent=2)
        return path

    def load(self) -> List[Dict[str, Any]]:
        """All migration files, oldest first. Raises ValueError if two files share a version."""
        migrations, files = [], {}
        for filename in sorted(os.listdir(self.migrations_dir)):
            if filename.endswith('.json'):
                with open(os.path.join(self.migrations_dir, filename), encoding='utf-8') as f:
                    migration = json.load(f)
                version = migration['version']
                if version in files:
                    raise ValueError(f"Duplicate migration version {version}: {files[version]} and {filename}")
                files[version] = filename
                migrations.append(migration)
        return sorted(migrations, key=lambda m: m['version'])

    async def _ensure_table(self) -> None:
        db = self._db()
        if db.dbms != 'mongodb':
            await db.query(f'CREATE TABLE IF NOT EXISTS {db.q(MIGRATIONS_TABLE)} ('
                           'version VARCHAR(64) PRIMARY KEY, description TEXT, executed_at TIMESTAMP)')

    async def applied(self) -> List[str]:
        """Versions already applied, oldest first."""
        await self._ensure_table()
        rows = await self._db().find(MIGRATIONS_TABLE, sort='version')
        return [row['version'] for row in rows]

    @staticmethod
    def _check(migrations: List[Dict[str, Any]], direction: str) -> None:
        """Refuse a migration whose direction has no 'operations' list (an empty list is fine)."""
        for m in migrations:
            ops = m.get(direction)
            if not isinstance(ops, dict) or not isinstance(ops.get('operations'), list):
                raise ValueError(f"Migration {m.get('version')} needs a '{direction}': {{'operations': [...]}} list")

    async def _apply(self, migration: Dict[str, Any], direction: str) -> None:
        db = self._db()
        mongo = db.dbms == 'mongodb'
        for op in migration[direction]['operations']:
            kind = op['type']
            if kind == 'create_table' and not mongo:
                cols = ', '.join(f"{db.q(c['name'])} {c['type']}" for c in op['columns'])
                await db.query(f"CREATE TABLE {db.q(op['table'])} ({cols})")
            elif kind == 'drop_table':
                await db.drop_table(op['table'])
            elif kind == 'add_column' and not mongo:
                await db.query(f"ALTER TABLE {db.q(op['table'])} ADD COLUMN {db.q(op['column'])} {op['column_type']}")
            elif kind == 'drop_column' and not mongo:
                await db.query(f"ALTER TABLE {db.q(op['table'])} DROP COLUMN {db.q(op['column'])}")
            elif kind == 'create_index':
                await db.create_index(op['table'], op['columns'], unique=op.get('unique', False), name=op.get('name'))
            elif kind == 'custom_sql' and not mongo:
                await db.query(op['sql'])
            elif kind == 'mongodb_command' and mongo:
                await db.query(op['command'])
            elif kind not in ('create_table', 'add_column', 'drop_column', 'custom_sql', 'mongodb_command'):
                raise ValueError(f"Unknown migration operation: {kind}")

    @staticmethod
    def _atomic(db):
        # ponytail: MongoDB migrations run without a transaction (transactions need a replica set, and
        # collection/index DDL can't join one anyway). A failing Mongo migration may be half-applied.
        return nullcontext() if db.dbms == 'mongodb' else db.transaction()

    async def migrate(self, target_version: Optional[str] = None) -> List[str]:
        """Apply pending migrations (up to target_version if given). Returns the versions applied.

        If target_version is already applied, newer migrations are rolled back instead.
        """
        migrations = self.load()  # before touching the database: raises on duplicate versions
        applied = await self.applied()
        if target_version is not None and target_version in applied:
            return await self._rollback_to(target_version, applied, migrations)
        db = self._db()
        pending = [m for m in migrations if m['version'] not in applied
                   and (target_version is None or m['version'] <= target_version)]
        self._check(pending, 'up')
        done = []
        for migration in pending:
            version = migration['version']
            async with self._atomic(db):
                await self._apply(migration, 'up')
                await db.insert_one(MIGRATIONS_TABLE, {'version': version,
                                                       'description': migration.get('description', ''),
                                                       'executed_at': datetime.now()})
            done.append(version)
        return done

    async def _recorded(self, version: str) -> bool:
        return await self._db().count(MIGRATIONS_TABLE, {'version': version}) > 0

    async def _rollback_to(self, target_version: str, applied: List[str],
                           migrations: List[Dict[str, Any]]) -> List[str]:
        db = self._db()
        by_version = {m['version']: m for m in migrations}
        to_undo = [v for v in reversed(applied) if v > target_version]
        missing = [v for v in to_undo if v not in by_version]
        if missing:
            # Deleting the history row without running 'down' would leave the schema change in place.
            raise FileNotFoundError(f"Can't roll back: migration file(s) missing for {', '.join(missing)}")
        self._check([by_version[v] for v in to_undo], 'down')
        undone = []
        for version in to_undo:
            row = None
            try:
                async with self._atomic(db):
                    # Claim the version before reversing it: of several concurrent rollbacks only the
                    # one that deletes the history row runs 'down' and reports the version as undone.
                    row = await db.find_one(MIGRATIONS_TABLE, {'version': version})
                    if await db.delete_one(MIGRATIONS_TABLE, {'version': version}) != 1:
                        row = None
                        continue
                    await self._apply(by_version[version], 'down')
            except BaseException:
                # Where the transaction didn't restore the claimed row (MongoDB has none here, MySQL
                # commits on DDL) put it back: the migration is still, at least partly, applied.
                if row is not None and not await self._recorded(version):
                    await db.insert_one(MIGRATIONS_TABLE, row)
                raise
            undone.append(version)
        return undone

    async def rollback(self, steps: int = 1) -> List[str]:
        """Roll back the last `steps` applied migrations. Returns the versions rolled back."""
        migrations = self.load()
        applied = await self.applied()
        if steps <= 0 or not applied:
            return []
        target = applied[-steps - 1] if steps < len(applied) else ''
        return await self._rollback_to(target, applied, migrations)
