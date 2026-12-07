"""The DuckDB analysis model and the analyze, verify and export command lines."""

import json

import pytest
from analysis_data import now_us, pin_ingest_clock, write_docs
from fakes import FakeBlobs, FakeFeed, FakeStore
from typer.testing import CliRunner

from mailroom_archive.analyze.views import QUERIES, connect, views_sql, write_views
from mailroom_archive.cli import app
from mailroom_archive.core.buckets import HOUR_US, bucket_end_us, bucket_of_us
from mailroom_archive.export.exporter import Exporter
from mailroom_archive.export.sinks import make_sinks
from mailroom_archive.seal.sealer import Sealer

runner = CliRunner()


@pytest.fixture(autouse=True)
def _ingest_clock(monkeypatch):
    pin_ingest_clock(monkeypatch)


@pytest.fixture
async def root(tmp_path):
    store, blobs = FakeStore(), FakeBlobs()
    await write_docs(store, 6, blobs=blobs, sim_run_id="run-1")
    feed = FakeFeed(store)
    t = now_us()
    at = bucket_end_us(bucket_of_us(t)) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    await Exporter(feed, store, make_sinks(tmp_path, "both"), blobs=blobs, clock=lambda: at).run_pass(
        since_us=t - HOUR_US
    )
    return tmp_path


@pytest.fixture(params=["parquet", "iceberg"])
def source(request):
    return request.param


def q(con, sql):
    return con.execute(sql).fetchall()


@pytest.mark.parametrize("name", sorted(QUERIES))
def test_every_standard_query_runs(root, source, name):
    con = connect(root, source)
    con.execute(QUERIES[name][1]).fetchall()


def test_views_have_their_documented_grain(root, source):
    con = connect(root, source)
    assert q(con, "SELECT count(*), count(DISTINCT (doc_id, seq)) FROM events") == [(36, 36)]
    assert q(con, "SELECT count(*), count(DISTINCT doc_id) FROM documents") == [(6, 6)]
    assert q(con, "SELECT count(*), count(DISTINCT (bucket, shard, seal_no)) FROM seals") == [(16, 16)]
    assert q(con, "SELECT count(*) FROM stage_changes") == [(18,)]
    assert q(con, "SELECT DISTINCT typeof(date), typeof(hour) FROM events") == [("DATE", "INTEGER")]


def test_typed_views_and_dimension_values(root, source):
    con = connect(root, source)
    assert q(con, "SELECT DISTINCT node, model, latency_ms, cost_usd FROM node_visits") == [
        ("classify", "m-small", 120.5, 0.0021)
    ]
    assert q(con, "SELECT DISTINCT field_path, origin, release FROM corrections") == [
        ("doc_type", "archive", False)
    ]
    assert q(con, "SELECT stage, head_seq, sim_run_id FROM documents WHERE doc_id = 'doc-0'") == [
        ("archived", 6, "run-1")
    ]


def test_answers_match_the_traffic(root, source):
    con = connect(root, source)
    # A4: three distinct contents over six arrivals, each seen twice
    assert sorted(r[1] for r in con.execute(QUERIES["A4"][1]).fetchall()) == [2, 2, 2]
    assert con.execute(QUERIES["A1"][1]).fetchall() == []  # the traffic happened in 2025
    assert sum(r[2] for r in con.execute(QUERIES["A1b"][1]).fetchall()) == 6  # ...and arrived now
    assert con.execute(QUERIES["A7"][1]).fetchall() == []  # no broken links
    assert [r[:3] for r in con.execute(QUERIES["A8"][1]).fetchall()] == [("run-1", 6, 36)]
    assert q(con, "SELECT bool_and(matches), sum(sealed_events) FROM seal_coverage") == [(True, 36)]


def test_seal_coverage_shows_a_missing_event(root, source):
    con = connect(root, source)
    con.execute("CREATE TABLE kept AS SELECT * FROM events WHERE NOT (doc_id = 'doc-1' AND seq = 2)")
    con.execute("CREATE OR REPLACE VIEW events AS SELECT * FROM kept")
    con.execute(views_sql(root, source).split("-- check:")[1].split("\n", 1)[1])  # rebuild coverage on top
    assert q(con, "SELECT count(*) FROM seal_coverage WHERE NOT matches") == [(1,)]


def test_a3_takes_the_newest_observation_not_the_last_written():
    """Regression (PR 5 review): an older stage observation written later (design section 6.5b)
    became the current stage while stage_at kept the newer time."""
    import duckdb

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(
        "CREATE TABLE stage_changes AS SELECT * FROM (VALUES "
        "('d1', 2, 'review', now() - INTERVAL 2 HOUR, 'contract', current_date), "
        "('d1', 3, 'archived', now() - INTERVAL 3 HOUR, 'contract', current_date), "  # replayed, older
        "('d2', 2, 'review', now() - INTERVAL 2 HOUR, 'contract', current_date), "
        "('d2', 3, 'processing', now() - INTERVAL 2 HOUR, 'contract', current_date), "  # same instant
        # within one millisecond, whole milliseconds compare equal: the later seq wins, not the
        # later microsecond
        "('d3', 2, 'review', TIMESTAMP '2026-01-01 12:00:00.000900', 'contract', current_date), "
        "('d3', 3, 'processing', TIMESTAMP '2026-01-01 12:00:00.000100', 'contract', current_date)"
        ") AS t(doc_id, seq, to_stage, occurred_at, doc_type, date)"
    )
    stuck = {r[0]: r[2] for r in con.execute(QUERIES["A3"][1]).fetchall()}
    assert stuck == {"d1": "review", "d2": "processing", "d3": "processing"}


def test_a4_ignores_arrivals_without_a_content_hash():
    """Regression (PR 5 review): arrivals with no content_sha256 grouped as one NULL "duplicate"."""
    import duckdb

    con = duckdb.connect()
    con.execute(
        "CREATE TABLE events AS SELECT * FROM (VALUES "
        "('a', 'arrived', '{\"content_sha256\": \"x\"}', 'upload', now()), "
        "('b', 'arrived', '{\"content_sha256\": \"x\"}', 'gmail', now()), "
        "('c', 'arrived', '{}', 'upload', now()), "
        "('d', 'arrived', '{}', 'upload', now())"
        ") AS t(doc_id, kind, payload, channel, occurred_at)"
    )
    assert [(r[0], r[1]) for r in con.execute(QUERIES["A4"][1]).fetchall()] == [("x", 2)]


def test_views_only_name_datasets_that_exist(tmp_path):
    assert "CREATE OR REPLACE VIEW" not in views_sql(tmp_path)
    path = write_views(tmp_path)
    assert path.read_text().startswith("-- mailroom-archive analysis views")


def test_views_survive_an_awkward_root(tmp_path, root):
    assert "''" in views_sql(tmp_path / "it's here")  # quotes in a path are escaped


# ---- command line --------------------------------------------------------------------------


def test_cli_list_and_json_query(root):
    out = runner.invoke(app, ["analyze", "--list"])
    assert out.exit_code == 0 and "A8" in out.stdout
    out = runner.invoke(app, ["analyze", "--root", str(root), "-q", "a6", "--format", "json"])
    assert out.exit_code == 0, out.stdout
    assert json.loads(out.stdout)[0]["field_path"] == "doc_type"
    assert (root / "views-iceberg.sql").exists()  # the default source with both outputs on
    out = runner.invoke(
        app, ["analyze", "--root", str(root), "--source", "parquet", "-q", "A6", "--format", "json"]
    )
    assert out.exit_code == 0 and (root / "views.sql").exists()


def test_cli_sql_csv(root):
    out = runner.invoke(
        app, ["analyze", "--root", str(root), "--sql", "SELECT count(*) AS n FROM events", "--format", "csv"]
    )
    assert out.exit_code == 0 and out.stdout.splitlines() == ["n", "36"]


def test_cli_refuses_bad_input(tmp_path, root):
    assert runner.invoke(app, ["analyze", "--root", str(tmp_path / "none"), "-q", "A1"]).exit_code == 1
    assert runner.invoke(app, ["analyze", "--root", str(root), "-q", "A9"]).exit_code == 2
    assert runner.invoke(app, ["verify", "seal", "2026133099"]).exit_code == 2


@pytest.mark.parametrize("name", ["A1b", "a1b", "A1B"])
def test_cli_runs_a1b_in_any_case(root, name):
    """Regression: the name was upper-cased before lookup, so A1b could never run."""
    out = runner.invoke(app, ["analyze", "--root", str(root), "-q", name, "--format", "json"])
    assert out.exit_code == 0, out.output
    assert sum(r["arrivals"] for r in json.loads(out.stdout)) == 6  # one per document


async def test_cli_empty_warehouse_is_a_clean_error(tmp_path):
    """Regression: an export with nothing in it, or a catalog with no tables, raised a traceback."""
    store = FakeStore()
    t = now_us()
    await Exporter(FakeFeed(store), store, make_sinks(tmp_path, "both"), clock=lambda: t).run_pass(
        since_us=t - HOUR_US
    )
    bare = tmp_path / "bare"
    (bare / "iceberg").mkdir(parents=True)
    (bare / "iceberg" / "catalog.db").touch()
    for where, source, args in [
        (tmp_path, "parquet", ["-q", "A1"]),
        (tmp_path, "iceberg", ["-q", "A1"]),
        (tmp_path, "parquet", []),  # the shell, too
        (bare, "iceberg", ["-q", "A1"]),
    ]:
        out = runner.invoke(app, ["analyze", "--root", str(where), "--source", source, *args])
        assert out.exit_code == 1 and isinstance(out.exception, SystemExit), (source, out.output)
        assert "mailroom-archive export" in out.output


async def test_cli_names_a_missing_seal_view_cleanly(tmp_path):
    """Regression: SQL over a view the warehouse does not have yet raised a traceback."""
    store, blobs = FakeStore(), FakeBlobs()
    await write_docs(store, 2, blobs=blobs)
    t = now_us()
    at = bucket_end_us(bucket_of_us(t)) + HOUR_US
    await Exporter(
        FakeFeed(store), store, make_sinks(tmp_path, "both"), blobs=blobs, clock=lambda: at
    ).run_pass(since_us=t - HOUR_US)
    out = runner.invoke(app, ["analyze", "--root", str(tmp_path), "--sql", "SELECT * FROM seal_coverage"])
    assert out.exit_code == 1 and isinstance(out.exception, SystemExit), out.output
    assert "seal_coverage" in out.output and "mailroom-archive seal" in out.output


def test_cli_refuses_conflicting_snapshot_selectors(root):
    """Regression (PR 5 review): --as-of was ignored beside --snapshot, and --source all
    compared the current Iceberg table, not the snapshot it was asked to verify."""
    out = runner.invoke(
        app,
        ["analyze", "--root", str(root), "--source", "iceberg", "--snapshot", "1", "--as-of", "2026-01-01"],
    )
    assert out.exit_code == 2 and "not both" in out.output
    out = runner.invoke(app, ["verify", "warehouse", "--root", str(root), "--snapshot", "1"])
    assert out.exit_code == 2 and "--source iceberg" in out.output


def test_repeated_passes_survive_a_store_outage(monkeypatch):
    """Regression (PR 5 review): a StoreUnavailable from one pass ended `seal --every`."""
    import mailroom_archive.cli as cli
    from mailroom_archive.store.session import StoreUnavailable

    class Done(Exception):
        pass

    calls = []

    async def one():
        calls.append(1)
        if len(calls) == 1:
            raise StoreUnavailable("down")
        raise Done

    monkeypatch.setattr("time.sleep", lambda _s: None)
    with pytest.raises(Done):  # the second pass ran
        cli._loop(one, every=1.0)
    calls.clear()
    with pytest.raises(StoreUnavailable):  # a single pass still fails
        cli._loop(one, every=None)


def test_cli_verify_warehouse_exit_codes(root):
    out = runner.invoke(app, ["verify", "warehouse", "--root", str(root), "--json"])
    assert out.exit_code == 0 and json.loads(out.stdout)["ok"]
    victim = next((root / "events").rglob("*.parquet"))
    victim.write_bytes(victim.read_bytes()[:-10] + b"0123456789")
    out = runner.invoke(app, ["verify", "warehouse", "--root", str(root)])
    assert out.exit_code == 1 and "files_unaltered" in out.stdout


async def test_parquet_views_count_a_part_being_replaced_once(tmp_path, monkeypatch):
    """Regression (PR 5 review): the views globbed every part, so between a replacement landing
    and the old parts' deletion (or after a crash there) each compacted row counted twice."""
    from mailroom_archive.export.warehouse import Warehouse

    store, blobs = FakeStore(), FakeBlobs()
    await write_docs(store, 3, blobs=blobs)
    t, minute = now_us(), 60_000_000
    feed = FakeFeed(store)

    async def export(at):
        await Exporter(feed, store, make_sinks(tmp_path, "parquet"), blobs=blobs, clock=lambda: at).run_pass(
            since_us=t - HOUR_US
        )

    await export(t + 3 * minute)
    await write_docs(store, 3, blobs=blobs, prefix="later")
    await export(t + 4 * minute)
    wh = Warehouse(tmp_path)
    old = wh.files("events")
    assert len(old) == 2

    def crash(*a, **k):
        raise RuntimeError("crash before the old parts are deleted")

    monkeypatch.setattr(Warehouse, "_finish_replace", crash)
    partition = dict(p.split("=", 1) for p in old[0].rsplit("/", 1)[0].split("/")[1:])
    with pytest.raises(RuntimeError):
        wh.replace("events", old, partition, wh.read(old))
    assert len(list((tmp_path / "events").rglob("*.parquet"))) == 3  # both generations on disk
    assert q(connect(tmp_path, "parquet"), "SELECT count(*) FROM events") == [(36,)]


def _serve_stale_manifest_once(monkeypatch, root, stale: bytes) -> None:
    """The first read of root's manifest returns `stale`: a writer saved a new manifest right
    after the reader read it."""
    from pathlib import Path

    from mailroom_archive.export.warehouse import MANIFEST

    real_bytes, real_text, served = Path.read_bytes, Path.read_text, []

    def stale_first(self):
        if self.name == MANIFEST and self.parent == root and not served:
            served.append(self)
            return True
        return False

    monkeypatch.setattr(Path, "read_bytes", lambda self: stale if stale_first(self) else real_bytes(self))
    monkeypatch.setattr(
        Path,
        "read_text",
        lambda self, *a, **k: stale.decode() if stale_first(self) else real_text(self, *a, **k),
    )


async def test_a_compaction_while_parts_are_listed_is_retried_not_dropped(tmp_path, monkeypatch):
    """Regression (PR 5 second review): a listing from the manifest read before a compaction
    finished saw the replaced parts deleted and dropped the partition without a word."""
    from mailroom_archive.export.warehouse import MANIFEST, Warehouse

    store, blobs = FakeStore(), FakeBlobs()
    feed, t, minute = FakeFeed(store), now_us(), 60_000_000
    for at, prefix in [(t + 3 * minute, "doc"), (t + 4 * minute, "later")]:
        await write_docs(store, 3, blobs=blobs, prefix=prefix)
        await Exporter(
            feed, store, make_sinks(tmp_path, "parquet"), blobs=blobs, clock=lambda at=at: at
        ).run_pass(since_us=t - HOUR_US)
    before = (tmp_path / MANIFEST).read_bytes()
    wh = Warehouse(tmp_path)
    old = wh.files("events")
    partition = dict(p.split("=", 1) for p in old[0].rsplit("/", 1)[0].split("/")[1:])
    wh.replace("events", old, partition, wh.read(old))
    _serve_stale_manifest_once(monkeypatch, tmp_path, before)
    assert q(connect(tmp_path, "parquet"), "SELECT count(*) FROM events") == [(36,)]


async def test_events_and_seals_are_listed_from_one_manifest_version(tmp_path, monkeypatch):
    """Regression (PR 5 second review): events and seals were listed from two manifest reads, so
    an export between them paired new seals with older events and coverage failed."""
    from analysis_data import advance_ingest_clock

    from mailroom_archive.export.warehouse import MANIFEST

    store, blobs = FakeStore(), FakeBlobs()
    feed, t = FakeFeed(store), now_us()
    before = None
    for prefix in ["doc", "later"]:
        await write_docs(store, 3, blobs=blobs, prefix=prefix)
        at = bucket_end_us(bucket_of_us(now_us())) + HOUR_US
        await Sealer(feed, clock=lambda at=at: at).run_pass(since_us=t)
        await Exporter(
            feed, store, make_sinks(tmp_path, "parquet"), blobs=blobs, clock=lambda at=at: at
        ).run_pass(since_us=t - HOUR_US)
        before = before or (tmp_path / MANIFEST).read_bytes()
        advance_ingest_clock(HOUR_US)
    _serve_stale_manifest_once(monkeypatch, tmp_path, before)
    con = connect(tmp_path, "parquet")
    assert q(con, "SELECT bool_and(matches) FROM seal_coverage") == [(True,)]
    assert q(con, "SELECT count(*) FROM events") == [(36,)]


def test_a_manifest_that_keeps_changing_stops_the_listing(tmp_path, monkeypatch):
    """A writer that saves on every attempt makes the listing fail loudly, never return parts
    from a manifest that was already replaced."""
    from itertools import count
    from pathlib import Path

    from mailroom_archive.analyze.views import ManifestBusy
    from mailroom_archive.export.warehouse import MANIFEST

    (tmp_path / MANIFEST).write_text("{}")
    version = count()
    monkeypatch.setattr(
        Path, "read_bytes", lambda self: json.dumps({"files": {}, "v": next(version)}).encode()
    )
    with pytest.raises(ManifestBusy):
        views_sql(tmp_path)
