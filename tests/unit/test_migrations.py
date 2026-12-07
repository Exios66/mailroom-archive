"""Migration loading, linting, planning and the runner (Cassandra itself: tests/integration)."""

import shutil
from pathlib import Path

import pytest
from fakes import FakeMigrationStore

from mailroom_archive.store import migrations as mig
from mailroom_archive.store.migrations import Applied, MigrationError, migrate, plan, require_current


def _schema(tmp_path: Path, files: dict[str, str]) -> Path:
    """A schema dir with the real bootstrap files and the given migrations (name -> CQL)."""
    shutil.copy(mig._REPO_SCHEMA / "keyspace.cql", tmp_path / "keyspace.cql")
    shutil.copy(mig._REPO_SCHEMA / "schema_version.cql", tmp_path / "schema_version.cql")
    for rel, text in files.items():
        p = tmp_path / "migrations" / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)
    (tmp_path / "migrations").mkdir(exist_ok=True)
    return tmp_path


T1 = "CREATE TABLE IF NOT EXISTS {ks}.a (k int PRIMARY KEY);"
T2 = "ALTER TABLE {ks}.a ADD IF NOT EXISTS v text;"
T3 = "CREATE TABLE IF NOT EXISTS {ks}.b (k int PRIMARY KEY);"


def test_shipped_migrations_load_in_order_and_are_rerunnable():
    ms = mig.load()
    assert [m.label for m in ms][:2] == ["0001_baseline", "0002_doc_timeline_run_id"]
    assert len(ms[0].files) == 12  # the baseline keeps one file per table
    mig.check_lint(ms)


@pytest.mark.parametrize(
    "files, error",
    [
        ({"0001_a.cql": T1, "0003_c.cql": T3}, "no gaps"),
        ({"0001_a.cql": T1, "0001_b.cql": T3}, "also"),
        ({"1_a.cql": T1}, "not a migration"),
        ({"0001_a.sql": T1}, "not a migration"),
        ({"0001_a/README": "x"}, "no .cql files"),
    ],
    ids=["gap", "duplicate", "short-number", "wrong-suffix", "empty-folder"],
)
def test_load_refuses_malformed_migration_sets(tmp_path, files, error):
    with pytest.raises(MigrationError, match=error):
        mig.load(_schema(tmp_path, files))


def test_folder_migration_applies_files_in_name_order(tmp_path):
    d = _schema(tmp_path, {"0001_base/20_b.cql": T3, "0001_base/10_a.cql": T1})
    store = FakeMigrationStore()
    migrate(store, "ks", "single", schema_dir=d)
    assert [s.split()[5] for s in store.executed] == ["ks.a", "ks.b"]


@pytest.mark.parametrize(
    "stmt, ok",
    [
        ("CREATE TABLE IF NOT EXISTS ks.t (k int PRIMARY KEY)", True),
        ("CREATE TABLE ks.t (k int PRIMARY KEY)", False),
        ("CREATE INDEX IF NOT EXISTS i ON ks.t (v)", True),
        (
            "CREATE OR REPLACE FUNCTION ks.f (a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'x'",
            True,
        ),
        ("DROP TABLE ks.t", False),
        ("DROP MATERIALIZED VIEW IF EXISTS ks.v", True),
        ("ALTER TABLE ks.t ADD v text", False),
        ("ALTER TABLE ks.t ADD IF NOT EXISTS v text", True),
        ("ALTER TABLE ks.t DROP v", False),
        ("ALTER TABLE ks.t DROP IF EXISTS v", True),
        ("ALTER TABLE ks.t RENAME a TO b", False),
        ("ALTER TABLE ks.t WITH comment = 'add a drop'", True),  # words inside strings do not count
        ("ALTER TABLE ks.address_book WITH gc_grace_seconds = 0", True),
        ("INSERT INTO ks.t (k) VALUES (1)", True),
    ],
)
def test_lint_accepts_only_rerunnable_ddl(stmt, ok):
    assert (mig.lint(stmt) is None) is ok


def test_lint_failure_stops_migrate_before_any_statement(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1, "0002_b.cql": "ALTER TABLE {ks}.a ADD v text;"})
    store = FakeMigrationStore()
    with pytest.raises(MigrationError, match="ADD needs ADD IF NOT EXISTS"):
        migrate(store, "ks", "single", schema_dir=d)
    assert store.executed == [] and not store.booted


def test_checksum_tracks_source_bytes_not_keyspace(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1})
    before = mig.load(d)[0].checksum
    (d / "migrations" / "0001_a.cql").write_text(T1 + " ")
    assert mig.load(d)[0].checksum != before


def test_render_fills_placeholders_and_refuses_bad_keyspace():
    [stmt] = mig.render_text("-- note\nCREATE KEYSPACE IF NOT EXISTS {ks} WITH r = {rf};", "arch", "small")
    assert stmt == "CREATE KEYSPACE IF NOT EXISTS arch WITH r = 3"
    with pytest.raises(ValueError):
        mig.render_text(T1, "x; DROP KEYSPACE y", "single")


def _applied(m, checksum=None):
    return Applied(m.version, m.name, checksum or m.checksum)


def test_plan_flags_drift_unknown_and_out_of_order(tmp_path):
    ms = mig.load(_schema(tmp_path, {"0001_a.cql": T1, "0002_b.cql": T2, "0003_c.cql": T3}))
    p = plan(ms, {1: _applied(ms[0], "edited"), 3: _applied(ms[2]), 4: Applied(4, "future", "x")})
    assert [m.version for m, _ in p.drifted] == [1]
    assert [m.version for m in p.out_of_order] == [2]
    assert [a.version for a in p.unknown] == [4]
    assert p.pending == [] and len(p.errors) == 3


def test_migrate_applies_pending_in_order_once(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1, "0002_b.cql": T2})
    store = FakeMigrationStore()
    r = migrate(store, "ks", "single", schema_dir=d, owner="me")
    assert [m.version for m in r.applied] == [1, 2] and r.already == 0
    assert sorted(store.rows) == [1, 2] and store.rows[2].applied_by == "me"
    assert store.lock is None
    r2 = migrate(store, "ks", "single", schema_dir=d)
    assert r2.applied == [] and r2.already == 2 and len(store.executed) == 2


def test_migrate_applies_only_new_migrations_after_an_upgrade(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1})
    store = FakeMigrationStore()
    migrate(store, "ks", "single", schema_dir=d)
    (d / "migrations" / "0002_b.cql").write_text(T2)
    r = migrate(store, "ks", "single", schema_dir=d)
    assert [m.version for m in r.applied] == [2] and store.executed[-1].startswith("ALTER TABLE ks.a")


def test_migrate_refuses_drift_and_applies_nothing(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1})
    store = FakeMigrationStore()
    migrate(store, "ks", "single", schema_dir=d)
    (d / "migrations" / "0001_a.cql").write_text(T1.replace("a (", "a2 ("))
    (d / "migrations" / "0002_b.cql").write_text(T2)
    with pytest.raises(MigrationError, match="source changed"):
        migrate(store, "ks", "single", schema_dir=d)
    assert len(store.executed) == 1 and sorted(store.rows) == [1] and store.lock is None


def test_migrate_refuses_a_keyspace_newer_than_the_code(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1})
    store = FakeMigrationStore()
    migrate(store, "ks", "single", schema_dir=d)
    store.rows[2] = Applied(2, "future", "x")
    with pytest.raises(MigrationError, match="newer than this checkout"):
        migrate(store, "ks", "single", schema_dir=d)


def test_migrate_waits_for_another_runner(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1})
    store = FakeMigrationStore()
    store.lock = "other:1"
    with pytest.raises(MigrationError, match=r"holds the lock \(other:1\)"):
        migrate(store, "ks", "single", schema_dir=d)
    assert store.executed == [] and store.lock == "other:1"


def test_failed_migration_is_not_recorded_and_reruns(tmp_path):
    """Cassandra DDL is not transactional: a half-applied migration must stay pending."""
    d = _schema(tmp_path, {"0001_a.cql": T1, "0002_b.cql": T2 + "\n" + T3})
    store = FakeMigrationStore()
    store.fail_on = "ks.b"
    with pytest.raises(RuntimeError):
        migrate(store, "ks", "single", schema_dir=d)
    assert sorted(store.rows) == [1] and store.lock is None
    store.fail_on = None
    r = migrate(store, "ks", "single", schema_dir=d)
    assert [m.version for m in r.applied] == [2] and sorted(store.rows) == [1, 2]


def test_lost_lock_stops_before_the_next_migration(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1, "0002_b.cql": T2})
    store = FakeMigrationStore()
    store.lose_lock_after = 1
    with pytest.raises(MigrationError, match="lost the migration lock during 0002_b"):
        migrate(store, "ks", "single", schema_dir=d)
    assert sorted(store.rows) == [1] and len(store.executed) == 1


def test_dry_run_changes_nothing(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1, "0002_b.cql": T2})
    store = FakeMigrationStore()
    r = migrate(store, "ks", "single", schema_dir=d, dry_run=True)
    assert [m.version for m in r.applied] == [1, 2]
    assert not store.booted and store.executed == [] and store.lock is None


def test_require_current_refuses_pending_or_drift_but_allows_newer(tmp_path):
    d = _schema(tmp_path, {"0001_a.cql": T1, "0002_b.cql": T2})
    store = FakeMigrationStore()
    with pytest.raises(MigrationError, match="0001_a: not applied"):
        require_current(store, d)
    migrate(store, "ks", "single", schema_dir=d)
    store.rows[3] = Applied(3, "from_a_newer_release", "x")
    require_current(store, d)  # rolling upgrade: additive migrations do not break this code
    store.rows[1] = Applied(1, "a", "edited")
    with pytest.raises(MigrationError, match="source changed"):
        require_current(store, d)


def test_render_keeps_comment_and_semicolon_markers_inside_strings():
    """Regression (review): `--` and `;` inside a quoted literal are data, not syntax."""
    text = (
        "INSERT INTO {ks}.c (name, position) VALUES ('a--b; c', 'it''s -- fine'); -- trailing\n"
        "/* block; comment */ UPDATE {ks}.c SET position = $$x;--y$$ WHERE name = 'n' // tail\n"
    )
    assert mig.render_text(text, "ks", "single") == [
        "INSERT INTO ks.c (name, position) VALUES ('a--b; c', 'it''s -- fine')",
        "UPDATE ks.c SET position = $$x;--y$$ WHERE name = 'n'",
    ]


def test_render_refuses_an_unterminated_string():
    with pytest.raises(MigrationError, match="unterminated"):
        mig.render_text("INSERT INTO {ks}.c (name) VALUES ('open);", "ks", "single")


def test_lock_is_renewed_before_every_statement(tmp_path):
    """Regression (review): one renewal per migration let a long baseline outlive the TTL."""
    d = _schema(tmp_path, {"0001_base/10_a.cql": T1, "0001_base/20_b.cql": T3})
    store = FakeMigrationStore()
    store.lose_lock_after = 1  # the second statement's renewal fails
    with pytest.raises(MigrationError, match="lost the migration lock during 0001_base"):
        migrate(store, "ks", "single", schema_dir=d)
    assert len(store.executed) == 1 and store.rows == {}


def test_lint_refuses_drop_and_recreate_in_one_migration(tmp_path):
    """Regression (review): a retry would drop rows written to the recreated table."""
    d = _schema(
        tmp_path,
        {"0001_a.cql": T1, "0002_b.cql": "DROP TABLE IF EXISTS {ks}.a;\n" + T1.replace("k int", "k text")},
    )
    with pytest.raises(MigrationError, match="drops and recreates table a"):
        migrate(FakeMigrationStore(), "ks", "single", schema_dir=d)


def test_schema_dir_prefers_the_copy_packaged_in_the_wheel(tmp_path, monkeypatch):
    """Regression (review): a wheel install has no repository `schema/` beside the package."""
    packaged = tmp_path / "pkg" / "schema"
    packaged.mkdir(parents=True)
    monkeypatch.setattr(mig, "_PACKAGED_SCHEMA", packaged)
    assert mig.default_schema_dir() == packaged
    monkeypatch.setattr(mig, "_PACKAGED_SCHEMA", tmp_path / "absent")
    assert mig.default_schema_dir() == mig._REPO_SCHEMA


def test_wheel_config_packages_the_schema():
    import tomllib

    cfg = tomllib.loads((mig._REPO_SCHEMA.parent / "pyproject.toml").read_text())
    force = cfg["tool"]["hatch"]["build"]["targets"]["wheel"]["force-include"]
    assert force["schema"] == "mailroom_archive/schema"
    assert mig._PACKAGED_SCHEMA.parent.name == "mailroom_archive"


@pytest.mark.parametrize(
    "stmt",
    ["ALTER TABLE ks.t ALTER v TYPE blob", "ALTER TABLE ks.t DROP COMPACT STORAGE"],
    ids=["column-type", "compact-storage"],
)
def test_lint_refuses_alters_not_known_to_be_rerunnable(stmt):
    """Regression (review): only guarded ADD/DROP/RENAME and option-only WITH alters can run twice."""
    assert mig.lint(stmt) is not None


def test_lock_written_by_a_failed_acquire_is_released(tmp_path):
    """Regression (review): an acquire that times out after storing the row left it for the TTL."""
    d = _schema(tmp_path, {"0001_a.cql": T1})

    class TimesOutAfterWrite(FakeMigrationStore):
        def acquire_lock(self, owner, ttl_s):
            self.lock = owner
            raise TimeoutError("write timeout after the row was stored")

    store = TimesOutAfterWrite()
    with pytest.raises(TimeoutError):
        migrate(store, "ks", "single", schema_dir=d, owner="me")
    assert store.lock is None and store.executed == []
