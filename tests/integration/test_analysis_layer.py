"""The analysis layer against real Cassandra: feed windows, seals, and the full path from the
shard writer through sealing and export to a warehouse that verifies on its own."""

import dataclasses
import secrets
import uuid

import pytest
from analysis_data import now_us, pin_ingest_clock, write_docs
from cassandra_fixtures import PROFILE

from mailroom_archive.blobs import FsBlobStore
from mailroom_archive.core.buckets import HOUR_US, bucket_end_us, bucket_of_us
from mailroom_archive.core.ids import event_id_us
from mailroom_archive.export.exporter import Exporter
from mailroom_archive.export.sinks import make_sinks
from mailroom_archive.seal.model import Leaf, make_seal
from mailroom_archive.seal.sealer import Sealer, head_cursor
from mailroom_archive.store.feed import (
    FeedStore,
    SealExists,
    head_position,
    head_seal,
    max_timeuuid,
    min_timeuuid,
)
from mailroom_archive.store.schema import apply_schema
from mailroom_archive.store.timeline import TimelineStore
from mailroom_archive.verify import verify_bucket
from mailroom_archive.verify.warehouse import sources_agree, verify_warehouse

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def own_ks(ks_session):
    """A keyspace of its own: export and seal passes read whole feed hours and the cursors."""
    name = "it_an_" + secrets.token_hex(4)
    apply_schema(ks_session, name, PROFILE)
    yield name
    ks_session.execute(f"DROP KEYSPACE IF EXISTS {name}", timeout=60)


def test_timeuuid_bounds_take_exactly_one_microsecond(ks_session, own_ks):
    """Cassandra's timeuuid order: our bounds must include every uuid of a microsecond
    (any clock_seq and node) and nothing either side."""
    ks_session.execute(f"CREATE TABLE IF NOT EXISTS {own_ks}.probe (p int, id timeuuid, PRIMARY KEY (p, id))")
    import random

    rng = random.Random(7)
    ids = [uuid.uuid1(node=rng.getrandbits(48), clock_seq=rng.getrandbits(14)) for _ in range(400)]
    for u in ids:
        ks_session.execute(f"INSERT INTO {own_ks}.probe (p, id) VALUES (0, %s)", (u,))
    for u in rng.sample(ids, 60):
        us = event_id_us(u)
        got = [
            r["id"]
            for r in ks_session.execute(
                f"SELECT id FROM {own_ks}.probe WHERE p = 0 AND id >= %s AND id <= %s",
                (min_timeuuid(us), max_timeuuid(us)),
            )
        ]
        assert u in got and all(event_id_us(g) == us for g in got)


async def test_seal_and_chain_head_round_trip(ks_session, own_ks):
    feed = FeedStore(ks_session, own_ks)
    leaves = [Leaf(uuid.uuid1(), bytes([i]) * 32) for i in range(3)]
    s0 = make_seal(
        bucket="2026010100", shard=5, seal_no=0, leaves=leaves[:2], prev_seal=b"", sealed_at_ms=1234567
    )
    s1 = make_seal(
        bucket="2026010100", shard=5, seal_no=1, leaves=leaves[2:], prev_seal=s0.seal_hash, sealed_at_ms=99
    )
    await feed.write_seal(s0, head_cursor=head_cursor(5), expected=None)
    await feed.write_seal(s1, head_cursor=head_cursor(5), expected=head_position(s0))
    assert await feed.seals_for_bucket("2026010100") == [s0, s1]  # every field, the hash included
    assert await feed.seals_for_day(20260101) == [s0, s1]
    assert head_seal(await feed.get_cursor(head_cursor(5))) == s1


async def test_a_seal_is_appended_only_from_the_head_its_writer_read(ks_session, own_ks):
    """Both writes are lightweight transactions: a writer whose head has moved on is refused
    before it writes, a stored seal is never replaced, and the same seal again is a no-op."""
    feed = FeedStore(ks_session, own_ks)
    first = make_seal(bucket="2026010101", shard=1, seal_no=0, leaves=[], prev_seal=b"", sealed_at_ms=1)
    rival = make_seal(bucket="2026010102", shard=1, seal_no=0, leaves=[], prev_seal=b"", sealed_at_ms=2)
    await feed.write_seal(first, head_cursor=head_cursor(1), expected=None)
    with pytest.raises(SealExists):  # read the head before `first` was appended
        await feed.write_seal(rival, head_cursor=head_cursor(1), expected=None)
    assert await feed.seals_for_bucket("2026010102") == []  # refused before writing anything
    assert head_seal(await feed.get_cursor(head_cursor(1))) == first
    other = dataclasses.replace(first, sealed_at_ms=9)
    with pytest.raises(SealExists):
        await feed.put_seal(other)
    await feed.put_seal(first)  # an insert finished from the head cursor
    assert await feed.seals_for_bucket("2026010101") == [first]


async def test_the_sealer_lease_admits_one_owner(ks_session, own_ks):
    feed = FeedStore(ks_session, own_ks)
    assert await feed.acquire_lease("it.lease", "a", 60)
    assert not await feed.acquire_lease("it.lease", "b", 60)
    assert await feed.renew_lease("it.lease", "a", 60)
    assert not await feed.renew_lease("it.lease", "b", 60)
    await feed.release_lease("it.lease", "b")  # not b's to drop
    assert not await feed.acquire_lease("it.lease", "b", 60)
    await feed.release_lease("it.lease", "a")
    assert await feed.acquire_lease("it.lease", "b", 60)
    ttl = ks_session.execute(f"SELECT TTL(position) AS t FROM {own_ks}.cursors WHERE name = 'it.lease'").one()
    assert 0 < ttl["t"] <= 60  # it lapses if its holder dies
    await feed.release_lease("it.lease", "b")


async def test_write_seal_export_and_verify_end_to_end(ks_session, own_ks, tmp_path, monkeypatch):
    pin_ingest_clock(monkeypatch)  # the traffic lands in one known hour, whatever the wall clock
    store, feed = TimelineStore(ks_session, own_ks), FeedStore(ks_session, own_ks)
    blobs = FsBlobStore(tmp_path / "blobs")
    t = now_us()
    await write_docs(store, 12, blobs=blobs, sim_run_id="it-run")
    rows = [r for s in range(16) for r in await feed.read_feed(bucket_of_us(t), s)]
    assert len(rows) == 72

    at = bucket_end_us(bucket_of_us(t)) + HOUR_US
    seal_rep = await Sealer(feed, clock=lambda: at).run_pass(since_us=t)
    assert seal_rep.ok and seal_rep.events_sealed == 72
    assert (await verify_bucket(feed, bucket_of_us(t))).ok

    root = tmp_path / "wh"
    rep = await Exporter(feed, store, make_sinks(root, "both"), blobs=blobs, clock=lambda: at).run_pass(
        since_us=t - HOUR_US
    )
    assert rep.ok and rep.events_written == 72 and rep.backfilled == 0
    for source in ("parquet", "iceberg"):
        v = verify_warehouse(root, source)
        assert v.ok and v.events == 72 and v.seals == 16, (source, [c for c in v.checks if not c.ok])
    assert sources_agree(root).ok
