"""The Iceberg output: same rows as Parquet, atomic snapshots, time travel, compaction, drift."""

import json

import pytest
from analysis_data import now_us, pin_ingest_clock, write_docs
from fakes import FakeBlobs, FakeFeed, FakeStore
from typer.testing import CliRunner

from mailroom_archive.analyze.views import connect, iceberg_state
from mailroom_archive.cli import app
from mailroom_archive.core.buckets import HOUR_US, bucket_end_us, bucket_of_us
from mailroom_archive.core.ids import event_id_us
from mailroom_archive.export.exporter import RESCAN_US, Exporter, watermark_cursor
from mailroom_archive.export.iceberg import VERSION_PROP, WATERMARK_PROP, open_tables
from mailroom_archive.export.schema import SchemaDrift
from mailroom_archive.export.sinks import make_sinks
from mailroom_archive.seal.sealer import Sealer
from mailroom_archive.verify.warehouse import sources_agree, verify_warehouse

MIN = 60_000_000


def run(store, feed, root, at, fmt="both", blobs=None):
    return Exporter(feed, store, make_sinks(root, fmt), blobs=blobs, clock=lambda: at).run_pass


@pytest.fixture(autouse=True)
def _ingest_clock(monkeypatch):
    pin_ingest_clock(monkeypatch)


@pytest.fixture
async def world(tmp_path):
    store, blobs = FakeStore(), FakeBlobs()
    await write_docs(store, 6, blobs=blobs)
    return store, FakeFeed(store), blobs, tmp_path, now_us()


def count(root, source, **pin):
    return connect(root, source, **pin).execute("SELECT count(*) FROM events").fetchone()[0]


async def test_both_outputs_hold_the_same_rows_and_verify(world):
    store, feed, blobs, root, t = world
    rep = await run(store, feed, root, t + 10 * MIN, blobs=blobs)(since_us=t - HOUR_US)
    assert rep.writes == {"parquet": 1, "iceberg": 1} and rep.events_written == 36
    assert count(root, "parquet") == count(root, "iceberg") == 36
    assert sources_agree(root).ok
    v = verify_warehouse(root, "iceberg")
    assert v.ok and v.events == 36 and v.snapshot is not None, [c for c in v.checks if not c.ok]


async def test_warehouse_under_a_path_that_needs_percent_encoding(world):
    """Regression (PR 5 review): with a space or a percent sign in the root, the encoded
    warehouse URI put data files in an encoded sibling directory outside the warehouse."""
    store, feed, blobs, tmp, t = world
    root = tmp / "a dir%20with space"
    await run(store, feed, root, t + 10 * MIN, fmt="iceberg", blobs=blobs)(since_us=t - HOUR_US)
    assert list((root / "iceberg").rglob("*.parquet"))  # data files under the root, not beside it
    assert [p.name for p in tmp.iterdir()] == [root.name]
    assert count(root, "iceberg") == 36
    v = verify_warehouse(root, "iceberg")
    assert v.ok and v.events == 36, [c for c in v.checks if not c.ok]


async def test_iceberg_only_writes_no_plain_parquet(world):
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 10 * MIN, fmt="iceberg", blobs=blobs)(since_us=t - HOUR_US)
    assert not (root / "events").exists() and not (root / "_manifest.json").exists()
    assert count(root, "iceberg") == 36


async def test_each_chunk_is_one_snapshot_carrying_its_watermark(world):
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 10 * MIN, blobs=blobs)(since_us=t - HOUR_US)
    events, _ = open_tables(root, create=False)
    snap = events.current_snapshot()
    assert int(snap.summary.additional_properties[WATERMARK_PROP]) == int(
        feed.cursors[watermark_cursor("iceberg")]
    )
    assert iceberg_state(root).watermark_us == int(feed.cursors[watermark_cursor("iceberg")])


async def test_rerun_adds_no_snapshot(world):
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, blobs=blobs)(since_us=t - HOUR_US)
    events, _ = open_tables(root, create=False)
    n = len(events.snapshots())
    rep = await run(store, feed, root, t + 4 * MIN, blobs=blobs)()
    events, _ = open_tables(root, create=False)
    assert rep.already_exported == 36 and len(events.snapshots()) == n


async def test_a_sink_added_later_is_filled_without_rewriting_the_other(world):
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, fmt="parquet", blobs=blobs)(since_us=t - HOUR_US)
    files = set(json.loads((root / "_manifest.json").read_text())["files"])
    rep = await run(store, feed, root, t + 4 * MIN, blobs=blobs)()
    assert rep.writes == {"parquet": 0, "iceberg": 1}
    assert set(json.loads((root / "_manifest.json").read_text())["files"]) == files
    assert sources_agree(root).ok


async def test_time_travel_reads_an_earlier_snapshot(world):
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, blobs=blobs)(since_us=t - HOUR_US)
    first = open_tables(root, create=False)[0].current_snapshot().snapshot_id
    await write_docs(store, 2, prefix="later", blobs=blobs)
    await run(store, feed, root, now_us() + 3 * MIN, blobs=blobs)()
    assert count(root, "iceberg") == 48
    assert count(root, "iceberg", snapshot_id=first) == 36
    out = CliRunner().invoke(
        app,
        [
            "analyze",
            "--root",
            str(root),
            "--snapshot",
            str(first),
            "--sql",
            "SELECT count(*) n FROM events",
            "--format",
            "csv",
        ],
    )
    assert out.exit_code == 0 and out.stdout.splitlines() == ["n", "36"]
    out = CliRunner().invoke(app, ["analyze", "--root", str(root), "--snapshots"])
    assert out.exit_code == 0 and str(first) in out.stdout and "watermark=" in out.stdout


async def test_closed_hour_is_compacted_in_one_overwrite_without_delete_files(world):
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, blobs=blobs)(since_us=t - HOUR_US)
    await write_docs(store, 3, prefix="later", blobs=blobs)
    await run(store, feed, root, now_us() + 3 * MIN, blobs=blobs)()
    events, _ = open_tables(root, create=False)
    before = len(list(events.scan().plan_files()))
    rep = await run(store, feed, root, bucket_end_us(bucket_of_us(t)) + 8 * HOUR_US, blobs=blobs)()
    events, _ = open_tables(root, create=False)
    tasks = list(events.scan().plan_files())
    assert before >= 2 and len(tasks) < before and rep.compacted_hours >= 2  # one per output
    assert all(not task.delete_files for task in tasks)
    assert count(root, "iceberg") == 54 and verify_warehouse(root, "iceberg").ok and sources_agree(root).ok


async def test_time_travel_never_lands_on_the_empty_half_of_a_compaction(world):
    """Regression (PR 5 review): pyiceberg commits an overwrite as a delete snapshot and then an
    append; --snapshot, --as-of and the snapshot list exposed the delete one, an empty hour."""
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, blobs=blobs)(since_us=t - HOUR_US)
    await write_docs(store, 3, prefix="later", blobs=blobs)
    await run(store, feed, root, now_us() + 3 * MIN, blobs=blobs)()
    await run(store, feed, root, bucket_end_us(bucket_of_us(t)) + 8 * HOUR_US, blobs=blobs)()
    events, _ = open_tables(root, create=False)
    half = next(s for s in events.snapshots() if s.summary.operation.value == "delete")
    assert count(root, "iceberg", as_of_ms=half.timestamp_ms) == 54  # lands on the append half
    with pytest.raises(ValueError, match="first half of a compaction"):
        iceberg_state(root, snapshot_id=half.snapshot_id)
    with pytest.raises(ValueError, match="first half of a compaction"):
        verify_warehouse(root, "iceberg", snapshot_id=half.snapshot_id)
    out = CliRunner().invoke(app, ["analyze", "--root", str(root), "--snapshots"])
    assert out.exit_code == 0 and str(half.snapshot_id) not in out.stdout


async def test_a_reader_never_pairs_events_with_newer_seals(world, monkeypatch):
    """Regression (PR 5 review): a reader loaded events, an exporter then committed more events
    and their seals, and the reader loaded those seals: seals for events its snapshot lacks."""
    import asyncio
    import threading

    from pyiceberg.catalog.sql import SqlCatalog

    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, fmt="iceberg", blobs=blobs)(since_us=t - HOUR_US)
    await write_docs(store, 3, prefix="later", blobs=blobs)
    at = bucket_end_us(bucket_of_us(t)) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t - HOUR_US)
    real_load, raced = SqlCatalog.load_table, []

    def load_then_race(self, name):
        table = real_load(self, name)
        if not raced:  # an export pass commits between the reader's two loads
            raced.append(name)
            th = threading.Thread(
                target=lambda: asyncio.run(run(store, feed, root, at, fmt="iceberg", blobs=blobs)())
            )
            th.start()
            th.join()
        return table

    monkeypatch.setattr(SqlCatalog, "load_table", load_then_race)
    v = verify_warehouse(root, "iceberg")
    assert raced and v.ok, [c for c in v.checks if not c.ok]


async def test_seals_verify_from_the_iceberg_tables(world):
    store, feed, blobs, root, t = world
    at = bucket_end_us(bucket_of_us(t)) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    await run(store, feed, root, at, blobs=blobs)(since_us=t - HOUR_US)
    await run(store, feed, root, at + MIN, blobs=blobs)()  # seals already there: no duplicates
    v = verify_warehouse(root, "iceberg")
    assert v.ok and v.seals == 16 and v.sealed_hours == 1, [c for c in v.checks if not c.ok]


async def test_table_written_with_another_schema_version_is_refused(world):
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, fmt="iceberg", blobs=blobs)(since_us=t - HOUR_US)
    events, _ = open_tables(root, create=False)
    with events.transaction() as tx:
        tx.set_properties({VERSION_PROP: "2"})
    with pytest.raises(SchemaDrift):
        await run(store, feed, root, t + 4 * MIN, fmt="iceberg", blobs=blobs)()


async def test_verify_catches_an_altered_iceberg_data_file(world):
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, fmt="iceberg", blobs=blobs)(since_us=t - HOUR_US)
    path = iceberg_state(root).events_files[0]
    with open(path, "ab") as f:
        f.write(b"x")
    v = verify_warehouse(root, "iceberg")
    assert not v.ok and any(c.name == "files_unaltered" and not c.ok for c in v.checks)


async def test_cli_verify_all_checks_both_outputs_and_their_agreement(world):
    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, blobs=blobs)(since_us=t - HOUR_US)
    out = CliRunner().invoke(app, ["verify", "warehouse", "--root", str(root), "--json"])
    body = json.loads(out.stdout)
    assert out.exit_code == 0 and [r["source"] for r in body["reports"]] == ["parquet", "iceberg"]
    assert body["agreement"]["ok"]


def test_unknown_export_format_is_refused(tmp_path):
    with pytest.raises(ValueError):
        make_sinks(tmp_path, "csv")


async def test_older_events_filled_into_a_new_sink_keep_their_feed_values(world):
    """Events older than the window that a sink lacks are looked up in the feed one by one, so
    they are not mislabelled as backfilled."""
    from analysis_data import doc_events

    from mailroom_archive.writer.pool import ShardPool

    store, feed, blobs, root, t = world
    await run(store, feed, root, t + 3 * MIN, fmt="parquet", blobs=blobs)(since_us=t - HOUR_US)
    pool = ShardPool(store, None, shards=4, retry_delays=(0, 0, 0), blobs=blobs)
    await pool.start()
    more = doc_events("doc-0", 0)[-1].model_copy(update={"source_ref": "test:doc-0:new"})
    await pool.submit_batch([more])
    await pool.stop()
    # a later window that holds only the new event: doc-0 is touched again, and Iceberg lacks
    # its first six events, which are older than the window
    new_us = event_id_us(store.feed_rows[-1].event_id)
    for sink in ("parquet", "iceberg"):  # as if Iceberg had been on all along, but lost rows
        feed.cursors[watermark_cursor(sink)] = str(new_us - 1 + RESCAN_US)
    rep = await run(store, feed, root, new_us + 10 * MIN, blobs=blobs)()
    assert rep.window_from_us == new_us - 1
    con = connect(root, "iceberg")
    rows = con.execute(
        "SELECT seq, feed_backfilled FROM events WHERE doc_id = 'doc-0' ORDER BY seq"
    ).fetchall()
    assert rows == [(s, False) for s in range(1, 8)] and rep.backfilled == 0


async def test_a_snapshot_never_claims_a_watermark_past_a_held_event(tmp_path):
    """Regression (PR 5 review): a chunk that held one document back for its payload still
    recorded the chunk's end as the snapshot's watermark."""
    from analysis_data import doc_events

    from mailroom_archive.writer.pool import ShardPool

    store, blobs = FakeStore(), FakeBlobs()
    pool = ShardPool(store, None, shards=2, retry_delays=(0, 0, 0), blobs=blobs)
    await pool.start()
    big = doc_events("big", 0)[0].model_copy(update={"payload": {"note": "x" * 20_000, "channel": "upload"}})
    await pool.submit_batch([big])
    await pool.submit_batch(doc_events("small", 1)[:1])
    await pool.stop()
    blobs.data.clear()
    t = now_us()
    held_at = min(event_id_us(r.event_id) for r in store.feed_rows if r.doc_id == "big")
    rep = await run(store, FakeFeed(store), tmp_path, t + 10 * MIN, fmt="iceberg", blobs=blobs)(
        since_us=t - HOUR_US
    )
    assert rep.payload_missing == 1 and count(tmp_path, "iceberg") == 1  # the other document
    events, _ = open_tables(tmp_path, create=False)
    assert int(events.current_snapshot().summary.additional_properties[WATERMARK_PROP]) < held_at
