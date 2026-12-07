import secrets

import pytest

from mailroom_archive.store import migrations as mig
from mailroom_archive.store.migrations import MigrationError, migrate, require_current
from mailroom_archive.store.schema import CassandraMigrationStore, apply_schema

pytestmark = pytest.mark.integration

TABLES = {
    "doc_timeline",
    "arrivals",
    "sightings_by_sha",
    "blobs",
    "events_by_time",
    "trace_io",
    "pending_rows",
    "docs_by_matter",
    "idempotency",
    "seals",
    "cursors",
    "sim_runs",
    "schema_version",
    "schema_lock",
    "dojo_runs",
    "dojo_run_docs",
    "dojo_run_events_by_doc",
    "dojo_runs_by_doc",
    "dojo_runs_by_day",
}


@pytest.fixture
def fresh_ks(ks_session):
    name = "it_" + secrets.token_hex(4)
    yield name
    ks_session.execute(f"DROP KEYSPACE IF EXISTS {name}", timeout=60)


def _columns(session, ks, table):
    rows = session.execute(
        "SELECT column_name FROM system_schema.columns WHERE keyspace_name = %s AND table_name = %s",
        (ks, table),
    )
    return {r["column_name"] for r in rows}


def test_migrate_creates_every_table_and_records_every_version(ks_session, ks):
    store = CassandraMigrationStore(ks_session, ks)
    assert set(store.tables()) == TABLES
    applied = store.applied()
    assert sorted(applied) == [m.version for m in mig.load()]
    assert all(applied[m.version].checksum == m.checksum for m in mig.load())
    assert "run_id" in _columns(ks_session, ks, "doc_timeline")
    require_current(store)


def test_migrate_twice_applies_nothing_the_second_time(ks_session, ks):
    before = CassandraMigrationStore(ks_session, ks).applied()
    assert set(apply_schema(ks_session, ks, "single")) == TABLES
    assert CassandraMigrationStore(ks_session, ks).applied() == before


def test_migrate_adopts_a_keyspace_built_before_versioning(ks_session, fresh_ks):
    """Keyspaces made by the old `schema apply` hold the baseline tables but no schema_version."""
    baseline = mig.load()[0]
    for stmt in mig.render_files(
        [mig.default_schema_dir() / "keyspace.cql", *baseline.files], fresh_ks, "single"
    ):
        ks_session.execute(stmt, timeout=60)
    store = CassandraMigrationStore(ks_session, fresh_ks)
    assert store.applied() == {}
    with pytest.raises(MigrationError, match="not applied"):
        require_current(store)
    result = migrate(store, fresh_ks, "single")
    assert [m.label for m in result.applied] == [m.label for m in mig.load()]
    assert "run_id" in _columns(ks_session, fresh_ks, "doc_timeline")


def test_a_held_lock_stops_a_second_runner(ks_session, fresh_ks):
    store = CassandraMigrationStore(ks_session, fresh_ks)
    migrate(store, fresh_ks, "single")
    assert store.acquire_lock("other:1", 60) is None
    try:
        with pytest.raises(MigrationError, match=r"holds the lock \(other:1\)"):
            migrate(store, fresh_ks, "single", owner="me:2")
        assert store.renew_lock("me:2", 60) is False
        store.release_lock("me:2")  # not ours: must not release it
        assert store.acquire_lock("me:2", 60) == "other:1"
    finally:
        store.release_lock("other:1")
    assert store.acquire_lock("me:2", 60) is None
    store.release_lock("me:2")
