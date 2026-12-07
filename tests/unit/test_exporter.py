"""The feed exporter and the warehouse: incremental, idempotent, reconciled, recoverable."""

import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from analysis_data import advance_ingest_clock, now_us, pin_ingest_clock, write_docs
from fakes import FakeBlobs, FakeFeed, FakeStore

from mailroom_archive.core.buckets import HOUR_US, bucket_end_us, bucket_of_us
from mailroom_archive.core.ids import event_id_us
from mailroom_archive.export.exporter import FEED_TTL_US, TTL_WARN_US, Exporter, watermark_cursor
from mailroom_archive.export.schema import EVENTS, META_DATASET, META_VERSION, SchemaDrift
from mailroom_archive.export.sinks import make_sinks
from mailroom_archive.export.warehouse import MANIFEST, Warehouse, WarehouseLocked, file_sha256
from mailroom_archive.seal.model import make_seal
from mailroom_archive.seal.sealer import Sealer
from mailroom_archive.verify.warehouse import SEAL_GRACE_US, verify_warehouse

MIN = 60_000_000
WM = watermark_cursor("parquet")


@pytest.fixture(autouse=True)
def _ingest_clock(monkeypatch):
    pin_ingest_clock(monkeypatch)


@pytest.fixture
async def world(tmp_path):
    store = FakeStore()
    blobs = FakeBlobs()
    await write_docs(store, 6, blobs=blobs)
    return store, FakeFeed(store), blobs, tmp_path / "wh", now_us()


def exporter(store, feed, root, at, blobs=None, fmt="parquet"):
    return Exporter(feed, store, make_sinks(root, fmt), blobs=blobs, clock=lambda: at)


def table(root):
    files = [
        root / r
        for r, f in json.loads((root / MANIFEST).read_text())["files"].items()
        if f["dataset"] == "events"
    ]
    rows = []
    for f in files:
        rows += pq.ParquetFile(f).read().to_pylist()
    return rows


def failed(rep):
    return {c.name for c in rep.checks if not c.ok}


async def test_exports_every_event_once_and_verifies(world):
    store, feed, blobs, root, t = world
    rep = await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    rows = table(root)
    assert rep.events_written == len(rows) == 36 and rep.backfilled == 0 and rep.ok
    assert {(r["doc_id"], r["seq"]) for r in rows} == {(f"doc-{i}", s) for i in range(6) for s in range(1, 7)}
    assert int(feed.cursors[WM]) == t + 8 * MIN  # now minus the 2-minute settle
    assert all(not r["feed_backfilled"] for r in rows)
    v = verify_warehouse(root)
    assert v.ok and v.events == 36 and v.documents == 6, failed(v)


async def test_rerun_and_overlap_write_nothing_twice(world):
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 3 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    files = set(json.loads((root / MANIFEST).read_text())["files"])
    # the next pass re-scans the 5 minutes before the watermark, so it sees every event again
    rep = await exporter(store, feed, root, t + 4 * MIN, blobs).run_pass()
    assert rep.events_written == 0 and rep.already_exported == 36
    assert set(json.loads((root / MANIFEST).read_text())["files"]) == files


async def test_events_not_yet_settled_wait_for_the_next_pass(world):
    store, feed, blobs, root, t = world
    rep = await exporter(store, feed, root, t + MIN, blobs).run_pass(since_us=t - HOUR_US)
    assert rep.events_written == 0  # written less than 2 minutes before "now"
    rep = await exporter(store, feed, root, t + 3 * MIN, blobs).run_pass()
    assert rep.events_written == 36


async def test_lost_feed_row_is_backfilled_from_the_timeline(world):
    store, feed, blobs, root, t = world
    lost = store.feed_rows[8]
    feed.dropped.add(lost.event_id)
    rep = await exporter(store, feed, root, t + 2 * HOUR_US, blobs).run_pass(since_us=t - HOUR_US)
    row = next(r for r in table(root) if r["event_id"] == str(lost.event_id))
    assert rep.backfilled == 1 and row["feed_backfilled"]
    hour = next(r for r in rep.reconcile if r.bucket == lost.bucket)
    assert hour.warehouse_only == 1 and hour.unexplained == 0 and rep.ok
    v = verify_warehouse(root)
    assert v.ok and v.events_without_feed_row == 1


async def test_feed_rows_visible_after_their_window_are_repaired_by_reconciliation(world):
    store, feed, blobs, root, t = world
    late = [r for r in store.feed_rows if r.doc_id == "doc-5"]
    feed.hidden.update(r.event_id for r in late)  # doc-5's feed writes were still in flight
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    assert "doc-5" not in {r["doc_id"] for r in table(root)}
    feed.hidden.clear()
    # long past the re-scan window, with no new traffic on doc-5
    rep = await exporter(store, feed, root, bucket_end_us(late[0].bucket) + 3 * MIN, blobs).run_pass()
    hour = next(r for r in rep.reconcile if r.bucket == late[0].bucket)
    assert hour.repaired == 6 and hour.unexplained == 0 and rep.ok
    rows = [r for r in table(root) if r["doc_id"] == "doc-5"]
    assert len(rows) == 6 and not any(r["feed_backfilled"] for r in rows)
    assert verify_warehouse(root).ok


async def test_row_backfilled_before_its_feed_row_appeared_still_verifies_against_seals(world):
    """An event whose own feed row was in flight is backfilled (its document was touched by
    other rows); once the row lands and is sealed, the warehouse must still verify."""
    store, feed, blobs, root, t = world
    late = next(r for r in store.feed_rows if r.doc_id == "doc-5" and r.seq == 6)
    feed.hidden.add(late.event_id)
    rep = await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    assert rep.backfilled == 1
    feed.hidden.clear()
    at = bucket_end_us(late.bucket) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    await exporter(store, feed, root, at, blobs).run_pass()
    v = verify_warehouse(root)
    assert v.ok and v.events_without_feed_row == 1, failed(v)
    # regression (PR 5 review): the coverage view called this sealed, backfilled hour a mismatch
    from mailroom_archive.analyze.views import connect

    coverage = connect(root, "parquet").execute("SELECT bool_and(matches) FROM seal_coverage").fetchall()
    assert coverage == [(True,)]


async def test_a_row_that_lands_after_reconciliation_is_exported_before_its_seal(world):
    """Regression (PR 5 review): a feed row that became visible after its hour was reconciled,
    and was sealed before the seals were read, went out as a seal without its event."""
    store, feed, blobs, root, t = world
    late = [r for r in store.feed_rows if r.doc_id == "doc-5"]
    at = bucket_end_us(late[0].bucket) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)  # the seal holds doc-5's rows
    feed.hidden.update(r.event_id for r in late)  # not yet visible to the walk or reconcile
    real = feed.seals_for_day

    async def rows_land_now(day):
        feed.hidden.clear()
        return await real(day)

    feed.seals_for_day = rows_land_now
    rep = await exporter(store, feed, root, at, blobs).run_pass(since_us=t - HOUR_US)
    v = verify_warehouse(root)
    assert v.ok and v.events == 36 and v.seals == len(feed.seals), failed(v)
    assert rep.ok and rep.seals_withheld == 0


async def test_a_first_run_fills_the_hours_its_seals_cover(world):
    """Regression (PR 5 review): a first run with --since exported the seals of the hours
    before its window, whose quiet documents it never exported, so verify failed."""
    store, feed, blobs, root, t = world
    at = bucket_end_us(bucket_of_us(t)) + 8 * HOUR_US  # the hour is past the reconcile lookback
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    rep = await exporter(store, feed, root, at, blobs).run_pass(since_us=at - 10 * MIN)
    v = verify_warehouse(root)
    assert v.ok and v.events == 36 and v.seals == len(feed.seals), failed(v)
    assert rep.ok and rep.seals_withheld == 0


async def test_an_output_turned_on_later_replays_the_feed(world):
    """Regression (PR 5 review): the outputs shared one watermark, so Iceberg turned on more
    than six hours after Parquet never received the documents that had gone quiet."""
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    await exporter(store, feed, root, t + 8 * HOUR_US, blobs).run_pass()  # quiet hours pass
    rep = await exporter(store, feed, root, t + 9 * HOUR_US, blobs, fmt="both").run_pass()
    v = verify_warehouse(root, "iceberg")
    assert v.ok and v.events == 36, failed(v)
    assert rep.ok and rep.writes["parquet"] == 0 and rep.events_written == 36
    assert rep.watermarks["iceberg"] == rep.watermarks["parquet"] == t + 9 * HOUR_US - 2 * MIN


async def test_an_empty_timeline_under_a_head_fails_the_pass(world):
    """Regression (PR 5 review): head_ahead compared only with the last row, so a timeline
    with no rows at all under a head of 6 passed."""
    store, feed, blobs, root, t = world
    store.rows["doc-2"].clear()
    rep = await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    assert rep.head_ahead == 1 and not rep.ok


def test_seal_cover_search_finds_the_one_backfilled_event_that_was_sealed():
    """Regression (PR 5 review): with more than ten backfilled events only "all sealed" and
    "none sealed" were tried, so one sealed event among eleven failed a consistent hour."""
    import dataclasses
    import uuid

    from mailroom_archive.core.hashing import sha256
    from mailroom_archive.seal.model import Leaf
    from mailroom_archive.verify.warehouse import _best_cover

    def lf(i):
        return Leaf(uuid.uuid1(), sha256(str(i).encode()))

    fed, backfilled = [lf(i) for i in range(2)], [lf(100 + i) for i in range(11)]
    hour = make_seal(
        bucket="2026120614", shard=0, seal_no=0, leaves=[*fed, backfilled[4]], prev_seal=b"", sealed_at_ms=1
    )
    checks, undecided = _best_cover([hour], fed, backfilled, 0)
    assert all(c.ok for c in checks) and not undecided
    # a late seal names its events: those count as sealed without a search
    late = make_seal(
        bucket="2026120614",
        shard=0,
        seal_no=1,
        leaves=backfilled[:3],
        prev_seal=hour.seal_hash,
        sealed_at_ms=2,
    )
    checks, undecided = _best_cover([hour, late], fed, backfilled, 0)
    assert all(c.ok for c in checks) and not undecided
    # too many choices to search: undecided, never a confirmed mismatch
    many = [lf(200 + i) for i in range(30)]
    half = make_seal(
        bucket="2026120614", shard=0, seal_no=0, leaves=[*fed, *many[:15]], prev_seal=b"", sealed_at_ms=1
    )
    checks, undecided = _best_cover([half], fed, many, 0)
    assert undecided and all(c.ok for c in checks)
    # regression (PR 5 second review): past the budget, a failure no choice changes still fails
    altered = dataclasses.replace(half, seal_hash=bytes(32))
    checks, undecided = _best_cover([altered], fed, many, 0)
    assert undecided and [c.name for c in checks if not c.ok] == ["seal_hash"]
    # a count no choice can meet is still a failure
    checks, undecided = _best_cover([hour], fed[:1], [], 0)
    assert not all(c.ok for c in checks) and not undecided


async def _big_payload_doc(store, blobs, *also):
    """A document whose first event spills its payload to the blob store, and `also` documents
    written beside it; returns the blob store's contents, for a test to take away and restore."""
    from analysis_data import doc_events

    from mailroom_archive.writer.pool import ShardPool

    pool = ShardPool(store, None, shards=2, retry_delays=(0, 0, 0), blobs=blobs)
    await pool.start()
    big, small = doc_events("big", 0)[:2]
    big = big.model_copy(update={"payload": {"note": "x" * 20_000, "channel": "upload"}})
    await pool.submit_batch([big, small])
    for i, d in enumerate(also):
        await pool.submit_batch(doc_events(d, i + 1)[:1])
    await pool.stop()
    return dict(blobs.data)


async def test_a_first_run_held_by_a_missing_payload_keeps_its_place(tmp_path):
    """Regression (PR 5 review): a first run held at its first hour saved no watermark, so the
    next first run started later, walked past the held document, and once reconciliation's
    lookback had moved on, the event was never exported."""
    store, blobs = FakeStore(), FakeBlobs()
    kept = await _big_payload_doc(store, blobs)
    blobs.data.clear()
    t = now_us()
    feed = FakeFeed(store)
    first = t + FEED_TTL_US - HOUR_US - MIN  # a first run starts a minute before the events
    for at in (first, first + 5 * MIN):  # the blob is still missing
        rep = await exporter(store, feed, tmp_path, at, blobs).run_pass()
        assert rep.payload_missing == 1 and int(feed.cursors.get(WM, "0")) < t
    blobs.data.update(kept)
    rep = await exporter(store, feed, tmp_path, first + 10 * MIN, blobs).run_pass()
    assert rep.payload_missing == 0 and rep.events_written == 2
    v = verify_warehouse(tmp_path)
    assert v.events == 2 and "payloads_present" not in failed(v), failed(v)


async def test_seals_of_hours_the_feed_no_longer_holds_are_left_out(world):
    """Regression (PR 5 review): a replay read the seals of the day before its window; for an
    hour past the feed's TTL the empty feed read counted as covered, and the seal went out
    without its events."""
    store, feed, blobs, root, t = world
    at = t + 10 * MIN
    gone = bucket_of_us(at - FEED_TTL_US - 2 * HOUR_US)
    old = make_seal(bucket=gone, shard=0, seal_no=0, leaves=[_leaf(1)], prev_seal=b"", sealed_at_ms=1)
    feed.seals[(gone, 0, 0)] = old
    rep = await exporter(store, feed, root, at, blobs).run_pass()  # a first run: the full replay
    v = verify_warehouse(root)
    assert v.ok and v.seals == 0, failed(v)
    assert rep.ok and rep.seals_withheld == 0


async def test_a_seal_whose_feed_rows_are_gone_is_withheld(world):
    """Regression (PR 5 review): coverage looked only at the rows the feed still returned, so
    a shard-hour that had lost rows counted as covered."""
    store, feed, blobs, root, t = world
    at = bucket_end_us(bucket_of_us(t)) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    gone = [r for r in store.feed_rows if r.doc_id == "doc-5"]
    feed.dropped.update(r.event_id for r in gone)
    rep = await exporter(store, feed, root, at, blobs).run_pass(since_us=t - HOUR_US)
    v = verify_warehouse(root)
    assert v.ok and v.seals == len(feed.seals) - 1, failed(v)
    assert rep.seals_withheld == 1 and not rep.ok


def _leaf(i):
    import uuid

    from mailroom_archive.core.hashing import sha256
    from mailroom_archive.seal.model import Leaf

    return Leaf(uuid.uuid1(), sha256(str(i).encode()))


async def test_altered_feed_row_is_flagged_and_timeline_wins(world):
    store, feed, blobs, root, t = world
    victim = store.feed_rows[2]
    feed.tamper(victim.event_id, event_hash=b"\x01" * 32)
    rep = await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    assert rep.feed_mismatch == 1 and not rep.ok
    row = next(r for r in table(root) if r["event_id"] == str(victim.event_id))
    assert row["event_hash"] != "01" * 32


async def test_spilled_payload_is_exported_from_the_blob_store(tmp_path):
    store, blobs = FakeStore(), FakeBlobs()
    from analysis_data import doc_events

    from mailroom_archive.writer.pool import ShardPool

    pool = ShardPool(store, None, shards=2, retry_delays=(0, 0, 0), blobs=blobs)
    await pool.start()
    ev = doc_events("big", 0)[0].model_copy(update={"payload": {"note": "x" * 20_000, "channel": "upload"}})
    await pool.submit_batch([ev])
    await pool.stop()
    t = now_us()
    await exporter(store, FakeFeed(store), tmp_path, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    (row,) = table(tmp_path)
    assert row["payload_ref"] and len(row["payload"]) > 20_000
    assert verify_warehouse(tmp_path).ok


async def test_an_event_whose_payload_is_missing_waits_for_it(tmp_path):
    """Regression (PR 5 review): the row was exported with a null payload, the watermark moved
    on, and a pass after the blob came back skipped the event as already exported."""
    store, blobs = FakeStore(), FakeBlobs()
    kept = await _big_payload_doc(store, blobs)
    blobs.data.clear()  # the blob is gone by export time
    t = now_us()
    feed = FakeFeed(store)
    at = bucket_end_us(bucket_of_us(t)) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    rep = await exporter(store, feed, tmp_path, at, blobs).run_pass(since_us=t - HOUR_US)
    assert rep.payload_missing == 1 and not rep.ok and rep.events_written == 0
    assert rep.seals_withheld == 1  # the document's shard-hour: its events are not there yet
    held_at = min(event_id_us(r.event_id) for r in store.feed_rows)
    assert int(feed.cursors[WM]) < held_at  # held: the next pass reads that hour again
    blobs.data.update(kept)  # restored
    rep = await exporter(store, feed, tmp_path, at + MIN, blobs).run_pass()
    assert rep.ok and rep.events_written == 2 and rep.payload_missing == 0
    v = verify_warehouse(tmp_path)
    assert v.ok and v.events == 2 and v.seals == len(feed.seals), failed(v)


@pytest.mark.parametrize("crash_at", ["after_new_file", "before_new_file"])
async def test_replacement_interrupted_by_a_crash_counts_every_row_once(world, monkeypatch, crash_at):
    """Regression (PR 5 review): a crash after the replacement was listed but before the old
    parts were deleted left both generations on disk and in the manifest."""
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 3 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    await write_docs(store, 3, prefix="later", blobs=blobs)
    await exporter(store, feed, root, t + 4 * MIN, blobs).run_pass()
    wh = Warehouse(root)
    old = wh.files("events")
    assert len(old) == 2
    prefix = old[0].rsplit("/", 1)[0]
    partition = dict(p.split("=", 1) for p in prefix.split("/")[1:])
    table_ = wh.read(old)

    real_replace = os.replace

    def crash(*a, **k):
        raise RuntimeError("crash")

    def crash_on_parquet(src, dst):  # the manifest still saves; the new part never lands
        if str(dst).endswith(".parquet"):
            raise RuntimeError("crash")
        real_replace(src, dst)

    if crash_at == "after_new_file":
        monkeypatch.setattr(Warehouse, "_finish_replace", crash)
    else:
        monkeypatch.setattr("mailroom_archive.export.warehouse.os.replace", crash_on_parquet)
    with pytest.raises(RuntimeError):
        wh.replace("events", old, partition, table_)
    monkeypatch.undo()
    pin_ingest_clock(monkeypatch)  # undo() also lifted the pinned clock
    out = Warehouse(root).recover()
    assert out["replaced" if crash_at == "after_new_file" else "abandoned"] == 1
    v = verify_warehouse(root)
    assert v.ok and v.events == 54, failed(v)


def rewrite_first_row(root, **change):
    """Change the first row of an events file and re-list the file, as a writer would: only
    the data checks can catch it."""
    m = json.loads((root / MANIFEST).read_text())
    rel = next(r for r in m["files"] if r.startswith("events/"))
    rows = pq.ParquetFile(root / rel).read().to_pylist()
    rows[0].update(change)
    pq.write_table(pa.Table.from_pylist(rows, schema=EVENTS), root / rel)
    m["files"][rel]["sha256"] = file_sha256(root / rel)
    m["files"][rel]["bytes"] = (root / rel).stat().st_size
    (root / MANIFEST).write_text(json.dumps(m))
    return rows[0]


async def test_verify_reports_a_hash_column_that_is_not_hex(world):
    """Regression (PR 5 review): bytes.fromhex raised and stopped the whole verification."""
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    rewrite_first_row(root, payload_sha256="not-hex")
    assert {"payload_hash", "event_hash"} <= failed(verify_warehouse(root))


async def test_verify_fails_an_inline_payload_that_is_missing(world):
    """Regression (PR 5 review): a null payload with no payload_ref skipped the payload check,
    so the recorded digest vouched for content the warehouse does not hold."""
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    row = rewrite_first_row(root, payload=None)
    assert row["payload_ref"] is None
    assert failed(verify_warehouse(root)) == {"payloads_present"}


async def test_parts_of_a_closed_hour_are_compacted(world):
    store, feed, blobs, root, t = world
    ex = await exporter(store, feed, root, t + 3 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    await write_docs(store, 3, prefix="later", blobs=blobs)  # more traffic, same hour
    await exporter(store, feed, root, now_us() + 3 * MIN, blobs).run_pass()
    hour_parts = [r for r in json.loads((root / MANIFEST).read_text())["files"] if r.startswith("events/")]
    assert len(hour_parts) >= 2 and ex.compacted_hours == 0
    rep = await exporter(store, feed, root, bucket_end_us(bucket_of_us(t)) + 8 * HOUR_US, blobs).run_pass()
    files = [r for r in json.loads((root / MANIFEST).read_text())["files"] if r.startswith("events/")]
    assert rep.compacted_hours >= 1 and len(files) <= len(hour_parts) - 1
    rows = table(root)
    assert len(rows) == 54 == len({(r["doc_id"], r["seq"]) for r in rows})
    keys = [(r["doc_id"], r["seq"]) for r in pq.ParquetFile(root / files[0]).read().to_pylist()]
    assert keys == sorted(keys)  # sorted by (doc_id, seq) for pruning
    assert verify_warehouse(root).ok


async def test_seals_export_and_verify_from_parquet_alone(world):
    store, feed, blobs, root, t = world
    at = bucket_end_us(bucket_of_us(t)) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    rep = await exporter(store, feed, root, at, blobs).run_pass(since_us=t - HOUR_US)
    assert rep.seal_days >= 1
    v = verify_warehouse(root)
    assert v.ok and v.seals == 16 and v.sealed_hours == 1, failed(v)


async def test_warehouse_seal_for_a_shard_outside_the_feed_fails_verify(world):
    store, feed, blobs, root, t = world
    b, at = bucket_of_us(t), bucket_end_us(bucket_of_us(t)) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    feed.seals[(b, 16, 0)] = make_seal(
        bucket=b, shard=16, seal_no=0, leaves=[], prev_seal=b"", sealed_at_ms=1
    )
    await exporter(store, feed, root, at, blobs).run_pass(since_us=t - HOUR_US)
    assert failed(verify_warehouse(root)) == {"seal_shards"}


async def test_seals_wait_until_their_hour_is_exported(world):
    """Regression (PR 5 review): a seal for an hour past the export cutoff was exported early,
    so a snapshot could hold seals for events it did not hold yet."""
    store, feed, blobs, root, t = world
    at = bucket_end_us(bucket_of_us(t)) + HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    await exporter(store, feed, root, t + 2 * MIN, blobs).run_pass(since_us=t - HOUR_US)  # cutoff: t
    v = verify_warehouse(root)
    assert v.ok and v.seals == 0, failed(v)
    await exporter(store, feed, root, at, blobs).run_pass()
    v = verify_warehouse(root)
    assert v.ok and v.seals == 16, failed(v)


async def test_watermark_near_the_feed_ttl_is_flagged(world):
    store, feed, blobs, root, t = world
    feed.cursors[WM] = str(t - TTL_WARN_US - HOUR_US)
    rep = await exporter(store, feed, root, t, blobs).run_pass()
    assert rep.ttl_risk and not rep.ok


async def test_watermark_past_the_feed_ttl_is_held_not_advanced(world):
    """Regression (PR 5 review): a pass whose window began past the feed TTL walked on and
    moved the watermark over events whose feed rows were already gone."""
    store, feed, blobs, root, t = world
    stale = str(t - FEED_TTL_US - HOUR_US)
    feed.cursors[WM] = stale
    rep = await exporter(store, feed, root, t, blobs).run_pass()
    assert rep.feed_expired and not rep.ok and rep.events_written == 0
    assert feed.cursors[WM] == stale


async def test_timeline_rows_missing_below_the_head_fail_the_pass(world):
    """Regression (PR 5 review): a head past the last timeline row was only logged."""
    store, feed, blobs, root, t = world
    del store.rows["doc-2"][6]  # the head still says seq 6
    rep = await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    assert rep.head_ahead == 1 and not rep.ok


async def test_second_exporter_on_the_same_root_is_refused(tmp_path):
    a, b = Warehouse(tmp_path), Warehouse(tmp_path)
    with a.lock():
        with pytest.raises(WarehouseLocked):
            with b.lock():
                pass


# ---- schema and drift --------------------------------------------------------------------


async def test_every_file_carries_the_schema_and_its_version(world):
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    manifest = json.loads((root / MANIFEST).read_text())
    for rel in manifest["files"]:
        if rel.startswith("events/"):
            s = pq.read_schema(root / rel)
            assert s.remove_metadata().equals(EVENTS.remove_metadata())
            assert s.metadata[b"mailroom_archive.schema_version"] == b"1"
    assert manifest["datasets"]["events"] == {"schema_version": 1}


async def test_exporter_refuses_a_dataset_written_with_another_schema_version(world):
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    m = json.loads((root / MANIFEST).read_text())
    m["datasets"]["events"]["schema_version"] = 2
    (root / MANIFEST).write_text(json.dumps(m))
    with pytest.raises(SchemaDrift):
        await exporter(store, feed, root, t + 20 * MIN, blobs).run_pass()


async def test_foreign_or_drifted_file_is_not_adopted_and_fails_verify(world):
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    rel = next(r for r in json.loads((root / MANIFEST).read_text())["files"] if r.startswith("events/"))
    tbl = pq.ParquetFile(root / rel).read()
    drifted = tbl.drop_columns(["feed_backfilled"])  # someone's ad-hoc writer, an older schema
    pq.write_table(drifted, (root / rel).parent / "part-foreign.parquet")
    rep = await exporter(store, feed, root, t + 20 * MIN, blobs).run_pass()
    assert rep.recovered["parquet"]["foreign"] == 1 and rep.recovered["parquet"]["adopted"] == 0
    assert "files_listed" in failed(verify_warehouse(root))


# ---- crash recovery and tamper evidence ---------------------------------------------------


async def test_recovery_adopts_unlisted_parts_keeps_missing_as_lost_and_clears_temp(world):
    """A listed file that is gone cannot be a crash (regression, PR 5 review: recovery forgot it,
    so verify could no longer report it): it is kept as lost and fails files_present."""
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    m = json.loads((root / MANIFEST).read_text())
    rel = next(r for r in m["files"] if r.startswith("events/"))
    del m["files"][rel]  # crash after the rename, before the manifest write
    gone = "events/date=2000-01-01/hour=00/part-gone.parquet"
    m["files"][gone] = dict(m["files"].get(rel, {}), dataset="events")
    (root / MANIFEST).write_text(json.dumps(m))
    (root / rel).parent.joinpath(".part-x.parquet.tmp").write_bytes(b"partial")
    rep = await exporter(store, feed, root, t + 11 * MIN, blobs).run_pass()
    assert rep.recovered["parquet"] == {
        "lost": 1,
        "adopted": 1,
        "restored": 0,
        "temp_removed": 1,
        "foreign": 0,
        "replaced": 0,
        "abandoned": 0,
    }
    assert rep.events_written == 0
    v = verify_warehouse(root)
    assert failed(v) == {"files_present"}
    assert next(c for c in v.checks if not c.ok).examples == [gone]
    # and a later pass, which finds nothing new to recover, still reports it
    await exporter(store, feed, root, t + 12 * MIN, blobs).run_pass()
    assert failed(verify_warehouse(root)) == {"files_present"}


async def test_a_lost_file_comes_back_only_as_it_was(world):
    """Regression (PR 5 review): any same-schema file at a lost path was adopted and the lost
    record dropped, so verify no longer reported the change."""
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    rel = next(r for r in Warehouse(root).files("events"))
    saved = (root / rel).read_bytes()
    (root / rel).unlink()
    assert Warehouse(root).recover()["lost"] == 1
    rows = pq.read_table(pa.BufferReader(saved))
    pq.write_table(rows.slice(0, 1), root / rel)  # another file, same schema, at that path
    out = Warehouse(root).recover()
    assert out["restored"] == out["adopted"] == 0 and out["foreign"] == 1
    assert failed(verify_warehouse(root)) == {"files_present", "files_listed"}
    (root / rel).write_bytes(saved)  # the original, back from a backup
    assert Warehouse(root).recover()["restored"] == 1
    assert verify_warehouse(root).ok


def test_new_partition_directories_are_synced_into_their_parents(tmp_path, monkeypatch):
    """Regression (PR 5 review): only the part's own directory was synced, so a power cut
    could lose a new date or hour directory's entry while the manifest listed its part."""
    import mailroom_archive.export.warehouse as wmod

    synced: list[str] = []
    real = wmod._fsync_dir
    monkeypatch.setattr(wmod, "_fsync_dir", lambda p: (synced.append(str(p)), real(p)))
    wh = Warehouse(tmp_path)
    with wh.lock():
        wh.write_part("events", {"date": "2026-12-07", "hour": "05"}, pa.Table.from_pylist([], schema=EVENTS))
    for d in ("", "/events", "/events/date=2026-12-07"):  # each new directory's parent
        assert str(tmp_path) + d in synced


async def test_recovery_leaves_the_iceberg_output_alone(world):
    """Regression (PR 5 review): recover() walked the whole root, read every Iceberg data file's
    footer as a foreign Parquet file on each pass, and could delete its temporary files."""
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs, fmt="both").run_pass(since_us=t - HOUR_US)
    assert any((root / "iceberg").rglob("*.parquet"))
    keep = root / "iceberg" / ".theirs.tmp"
    keep.write_bytes(b"not ours")
    out = Warehouse(root).recover()
    assert out == dict.fromkeys(out, 0) and keep.exists()


async def test_verify_catches_an_edited_file_and_an_edited_row(world):
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    m = json.loads((root / MANIFEST).read_text())
    rel = next(r for r in m["files"] if r.startswith("events/"))
    rows = pq.ParquetFile(root / rel).read().to_pylist()
    rows[0]["payload"] = '{"edited":true}'
    pq.write_table(pa.Table.from_pylist(rows, schema=EVENTS), root / rel)
    assert "files_unaltered" in failed(verify_warehouse(root))
    # an editor who also rewrites the manifest still fails the recomputed hashes
    m["files"][rel]["sha256"] = file_sha256(root / rel)
    m["files"][rel]["bytes"] = (root / rel).stat().st_size
    (root / MANIFEST).write_text(json.dumps(m))
    assert failed(verify_warehouse(root)) == {"payload_hash"}


async def test_verify_catches_a_relinked_row_whose_own_hash_was_recomputed(world):
    """A forger who changes a row's prev_hash and recomputes its event_hash passes the row's
    own hash check; the next row's link still breaks."""
    from mailroom_archive.core.hashing import event_hash

    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    m = json.loads((root / MANIFEST).read_text())
    rel = next(r for r in m["files"] if r.startswith("events/"))
    rows = pq.ParquetFile(root / rel).read().to_pylist()
    r = next(x for x in rows if x["doc_id"] == "doc-0" and x["seq"] == 3)
    r["prev_hash"] = "00" * 32
    r["event_hash"] = event_hash(
        doc_id=r["doc_id"],
        seq=r["seq"],
        kind=r["kind"],
        occurred_us=r["occurred_us"],
        actor=r["actor"],
        source=r["source"],
        source_ref=r["source_ref"],
        payload_sha256=bytes.fromhex(r["payload_sha256"]),
        prev_hash=bytes(32),
    ).hex()
    pq.write_table(pa.Table.from_pylist(rows, schema=EVENTS), root / rel)
    m["files"][rel].update(sha256=file_sha256(root / rel), bytes=(root / rel).stat().st_size)
    (root / MANIFEST).write_text(json.dumps(m))
    assert failed(verify_warehouse(root)) == {"prev_link"}


def test_dedupe_keeps_the_row_that_came_from_the_feed():
    from mailroom_archive.export.sinks import dedupe_sorted

    base = {f.name: None for f in EVENTS}
    base.update(
        doc_id="d",
        seq=1,
        event_id="e",
        feed_shard=0,
        kind="annotation",
        actor="a",
        source="s",
        source_ref="r",
        occurred_us=1,
        occurred_at=1,
        ingested_at=1,
        payload_sha256="",
        prev_hash="",
        event_hash="h",
    )
    feed_row = dict(base, feed_backfilled=False, stage="feed")
    timeline_row = dict(base, feed_backfilled=True, stage="from-timeline")
    for rows in ([feed_row, timeline_row], [timeline_row, feed_row]):  # whichever part came first
        out = dedupe_sorted(pa.Table.from_pylist(rows, schema=EVENTS)).to_pylist()
        assert [(r["stage"], r["feed_backfilled"]) for r in out] == [("feed", False)]


async def _two_hours(tmp_path, *, seal: bool):
    """Traffic in two ingest hours, exported in full, sealed or not. Returns the warehouse root,
    the feed and the end of the first (older) hour."""
    store, blobs = FakeStore(), FakeBlobs()
    await write_docs(store, 3, blobs=blobs, prefix="early")
    first = bucket_of_us(now_us())
    advance_ingest_clock(HOUR_US)
    await write_docs(store, 3, blobs=blobs, prefix="later")
    feed, at = FakeFeed(store), bucket_end_us(bucket_of_us(now_us())) + HOUR_US
    if seal:
        await Sealer(feed, clock=lambda: at).run_pass(since_us=bucket_end_us(first) - HOUR_US)
    return store, feed, blobs, tmp_path / "wh", at, bucket_end_us(first)


async def test_verify_fails_an_hour_exported_without_seals(tmp_path):
    """Regression: a warehouse with events and no seals verified ok."""
    store, feed, blobs, root, at, first_end = await _two_hours(tmp_path, seal=False)
    await exporter(store, feed, root, at, blobs).run_pass(since_us=first_end - 2 * HOUR_US)
    v = verify_warehouse(root, now_us=first_end + SEAL_GRACE_US)
    assert failed(v) == {"seals_overdue"} and v.seals == 0
    assert all(
        e.startswith(bucket_of_us(first_end - 1)) for e in next(c for c in v.checks if not c.ok).examples
    )
    # inside the grace the sealer may simply not have run yet; the newest hour is never required
    assert verify_warehouse(root, now_us=first_end + SEAL_GRACE_US - 1).ok


async def test_verify_fails_a_sealed_hour_missing_one_shards_seal(tmp_path):
    """Regression: with any shard of an hour sealed, the other shards' events went unchecked."""
    store, feed, blobs, root, at, first_end = await _two_hours(tmp_path, seal=True)
    hour = bucket_of_us(first_end - 1)
    shard = next(s for (b, s, n) in sorted(feed.seals) if b == hour and feed.seals[(b, s, n)].event_count)
    complete = tmp_path / "complete"
    await exporter(store, feed, complete, at, blobs).run_pass(since_us=first_end - 2 * HOUR_US)
    assert verify_warehouse(complete, now_us=at).ok
    for key in [k for k in feed.seals if k[:2] == (hour, shard)]:
        del feed.seals[key]
    await exporter(store, feed, root, at, blobs).run_pass(since_us=first_end - 2 * HOUR_US)
    v = verify_warehouse(root, now_us=at)
    assert failed(v) == {"seals_overdue"}
    assert next(c for c in v.checks if not c.ok).examples == [f"{hour}/{shard}"]


async def test_an_unsealed_hour_before_a_sealed_empty_hour_is_overdue(tmp_path):
    """Regression (PR 5 second review): only hours with events counted as exported, so an hour
    followed by sealed empty hours was taken for the newest and its missing seal passed."""
    store, blobs = FakeStore(), FakeBlobs()
    await write_docs(store, 3, blobs=blobs)
    hour = bucket_of_us(now_us())
    feed, at = FakeFeed(store), bucket_end_us(hour) + 2 * HOUR_US
    await Sealer(feed, clock=lambda: at).run_pass(since_us=bucket_end_us(hour) - HOUR_US)
    shard = next(s for (b, s, n) in sorted(feed.seals) if b == hour and feed.seals[(b, s, n)].event_count)
    for key in [k for k in feed.seals if k[:2] == (hour, shard)]:
        del feed.seals[key]
    root = tmp_path / "wh"
    await exporter(store, feed, root, at, blobs).run_pass(since_us=bucket_end_us(hour) - 2 * HOUR_US)
    v = verify_warehouse(root, now_us=at)
    assert failed(v) == {"seals_overdue"}
    assert next(c for c in v.checks if not c.ok).examples == [f"{hour}/{shard}"]


async def test_hours_before_the_first_sealed_hour_are_counted_not_failed(tmp_path):
    """Regression (PR 5 second review): a first export writes a document's whole timeline, and
    its hours older than the feed keeps can never be sealed, yet they failed as overdue forever;
    a missing seal inside the coverage still fails."""
    store, feed, blobs, root, at, first_end = await _two_hours(tmp_path, seal=False)
    await Sealer(feed, clock=lambda: at).run_pass(since_us=first_end)  # the sealer starts later
    await exporter(store, feed, root, at, blobs).run_pass(since_us=first_end - 2 * HOUR_US)
    v = verify_warehouse(root, now_us=at + 10 * HOUR_US)
    assert v.ok, failed(v)
    before = next(c for c in v.checks if c.name == "hours_before_seal_coverage")
    assert before.count and all(e.startswith(bucket_of_us(first_end - 1)) for e in before.examples)


async def test_a_file_with_a_damaged_schema_version_is_foreign_not_a_crash(world):
    """Regression (PR 5 review): int() on a non-integer schema version raised, so one such file
    stopped every export pass and verify."""
    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 10 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    rel = next(r for r in json.loads((root / MANIFEST).read_text())["files"] if r.startswith("events/"))
    stray = (root / rel).with_name("part-stray.parquet")
    damaged = (
        pq.ParquetFile(root / rel)
        .read()
        .replace_schema_metadata({META_DATASET: b"events", META_VERSION: b"1.0"})
    )
    pq.write_table(damaged, stray)
    assert Warehouse(root).recover()["foreign"] == 1
    assert failed(verify_warehouse(root)) == {"files_listed"}


async def test_replaced_parts_are_durably_gone_before_the_intent_is_cleared(world, monkeypatch):
    """Regression (PR 5 review): only the root was synced, so after a power cut an old part
    could come back once the manifest no longer named the replacement, and be adopted twice."""
    import pathlib

    import mailroom_archive.export.warehouse as wmod

    store, feed, blobs, root, t = world
    await exporter(store, feed, root, t + 3 * MIN, blobs).run_pass(since_us=t - HOUR_US)
    await write_docs(store, 3, prefix="later", blobs=blobs)
    await exporter(store, feed, root, t + 4 * MIN, blobs).run_pass()
    wh = Warehouse(root)
    old = wh.files("events")
    part_dir = (root / old[0]).parent
    ops: list[tuple[str, str]] = []
    real_fsync, real_unlink, real_save = wmod._fsync_dir, pathlib.Path.unlink, Warehouse._save
    monkeypatch.setattr(wmod, "_fsync_dir", lambda p: (ops.append(("fsync", str(p))), real_fsync(p)))
    monkeypatch.setattr(
        pathlib.Path, "unlink", lambda self, **k: (ops.append(("unlink", str(self))), real_unlink(self, **k))
    )
    monkeypatch.setattr(Warehouse, "_save", lambda self: (ops.append(("save", "")), real_save(self)))
    partition = dict(p.split("=", 1) for p in old[0].rsplit("/", 1)[0].split("/")[1:])
    wh.replace("events", old, partition, wh.read(old))
    last_unlink = max(i for i, (op, _) in enumerate(ops) if op == "unlink")
    final_save = max(i for i, (op, _) in enumerate(ops) if op == "save")
    assert ("fsync", str(part_dir)) in ops[last_unlink:final_save]
