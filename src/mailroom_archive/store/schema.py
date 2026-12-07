"""Cassandra side of the schema migrations (`migrations.py` holds the rules and the plan)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from cassandra.cluster import Session

from .migrations import (
    SCHEMA_DIR,
    Applied,
    MigrationError,
    Profile,
    migrate,
)

_LOCK = "migrate"
_DDL_TIMEOUT_S = 60
_AGREEMENT_WAIT_S = 60


class CassandraMigrationStore:
    def __init__(self, session: Session, keyspace: str):
        self.session, self.ks = session, keyspace

    def _table_exists(self, table: str) -> bool:
        rows = self.session.execute(
            "SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s AND table_name = %s",
            (self.ks, table),
        )
        return bool(list(rows))

    def _ddl(self, statement: str) -> None:
        rs = self.session.execute(statement, timeout=_DDL_TIMEOUT_S)
        # The driver waits for agreement after DDL but only logs when it gives up; a later statement
        # on a node that has not seen the change would fail, so wait longer and then stop.
        if not rs.response_future.is_schema_agreed and not (
            self.session.cluster.control_connection.wait_for_schema_agreement(wait_time=_AGREEMENT_WAIT_S)
        ):
            raise MigrationError(f"nodes did not agree on the schema after: {statement[:80]}")

    def bootstrap(self, statements: list[str]) -> None:
        for stmt in statements:
            self._ddl(stmt)

    def applied(self) -> dict[int, Applied]:
        if not self._table_exists("schema_version"):
            return {}
        rows = self.session.execute(
            f"SELECT version, name, checksum, applied_at, applied_by FROM {self.ks}.schema_version"
        )
        return {r["version"]: Applied(**r) for r in rows}

    def acquire_lock(self, owner: str, ttl_s: int) -> str | None:
        row = self.session.execute(
            f"INSERT INTO {self.ks}.schema_lock (name, owner, acquired_at) VALUES (%s, %s, %s) "
            f"IF NOT EXISTS USING TTL {int(ttl_s)}",
            (_LOCK, owner, datetime.now(UTC)),
        ).one()
        return None if row["[applied]"] else row["owner"]

    def renew_lock(self, owner: str, ttl_s: int) -> bool:
        row = self.session.execute(
            f"UPDATE {self.ks}.schema_lock USING TTL {int(ttl_s)} SET owner = %s, acquired_at = %s "
            "WHERE name = %s IF owner = %s",
            (owner, datetime.now(UTC), _LOCK, owner),
        ).one()
        return bool(row["[applied]"])

    def release_lock(self, owner: str) -> None:
        self.session.execute(
            f"DELETE FROM {self.ks}.schema_lock WHERE name = %s IF owner = %s", (_LOCK, owner)
        )

    def execute(self, statement: str) -> None:
        self._ddl(statement)

    def record(self, row: Applied) -> None:
        stmt = (
            f"INSERT INTO {self.ks}.schema_version (version, name, checksum, applied_at, applied_by) "
            "VALUES (%s, %s, %s, %s, %s) IF NOT EXISTS"
        )
        res = self.session.execute(
            stmt, (row.version, row.name, row.checksum, row.applied_at, row.applied_by)
        )
        if not res.one()["[applied]"]:
            raise MigrationError(f"version {row.version} was recorded by another runner")

    def tables(self) -> list[str]:
        rows = self.session.execute(
            "SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s", (self.ks,)
        )
        return sorted(r["table_name"] for r in rows)


def apply_schema(
    session: Session, keyspace: str, profile: Profile, *, schema_dir: Path = SCHEMA_DIR
) -> list[str]:
    """Migrate the keyspace to the newest version; returns its table names."""
    store = CassandraMigrationStore(session, keyspace)
    migrate(store, keyspace, profile, schema_dir=schema_dir)
    return store.tables()
