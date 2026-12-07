"""Seals: the record and its hash, coverage checks, late seals, chains, and the sealer's passes."""

import dataclasses
import uuid

import pytest
from analysis_data import now_us, pin_ingest_clock, write_docs
from fakes import FakeFeed, FakeStore

from mailroom_archive.core.buckets import HOUR_US, bucket_end_us, bucket_of_us, bucket_start_us
from mailroom_archive.core.hashing import sha256
from mailroom_archive.seal.model import Leaf, find_late, make_seal, verify_links, verify_shard_hour
from mailroom_archive.seal.sealer import BUCKET_CURSOR, Sealer, head_cursor
from mailroom_archive.verify import verify_bucket

B = "2026120614"


def leaf(i, wt=None):
    return Leaf(uuid.uuid1(), sha256(str(i).encode()), wt)


def failed(checks):
    return {c.name for c in checks if not c.ok}


# ---- the seal record ---------------------------------------------------------------------


def test_hour_seal_verifies_and_late_seal_covers_its_leaves():
    ls = [leaf(i) for i in range(5)]
    s0 = make_seal(bucket=B, shard=3, seal_no=0, leaves=ls[:4], prev_seal=b"", sealed_at_ms=1)
    s1 = make_seal(bucket=B, shard=3, seal_no=1, leaves=ls[4:], prev_seal=s0.seal_hash, sealed_at_ms=2)
    assert s0.leaf_ids == () and s1.leaf_ids == (ls[4].event_id,)
    assert failed(verify_shard_hour([s0, s1], ls, shard=3)) == set()


@pytest.mark.parametrize(
    "tamper,check",
    [
        (lambda ls, s: ls.pop(1), "merkle_root"),  # an event deleted
        (lambda ls, s: ls.__setitem__(2, dataclasses.replace(ls[2], event_hash=b"\x00" * 32)), "merkle_root"),
        (lambda ls, s: ls.append(leaf(99)), "all_events_sealed"),  # an event slipped in, unsealed
        (lambda ls, s: s.__setitem__(0, dataclasses.replace(s[0], event_count=3)), "seal_hash"),
    ],
)
def test_tampering_is_named(tamper, check):
    ls = [leaf(i) for i in range(4)]
    seals = [make_seal(bucket=B, shard=0, seal_no=0, leaves=ls, prev_seal=b"", sealed_at_ms=1)]
    tamper(ls, seals)
    assert check in failed(verify_shard_hour(seals, ls, shard=0))


def test_missing_hour_seal_fails():
    assert failed(verify_shard_hour([], [leaf(1)], shard=0)) == {"hour_seal_present"}


def test_leaf_order_is_by_event_time_not_input_order():
    ls = [leaf(i) for i in range(6)]
    a = make_seal(bucket=B, shard=0, seal_no=0, leaves=ls, prev_seal=b"", sealed_at_ms=1)
    b = make_seal(bucket=B, shard=0, seal_no=0, leaves=list(reversed(ls)), prev_seal=b"", sealed_at_ms=1)
    assert a.merkle_root == b.merkle_root and a.first_event == ls[0].event_id


def test_find_late_picks_the_events_written_after_the_seal():
    early = [leaf(i, wt=100) for i in range(5)]
    s0 = make_seal(bucket=B, shard=0, seal_no=0, leaves=early, prev_seal=b"", sealed_at_ms=1)
    late = leaf(9, wt=5_000)
    # an older row written just before the seal is also a candidate; only the right subset fits
    assert find_late(s0, [], early + [late], since_us=50) == [late]
    assert find_late(s0, [], early, since_us=50) == []


def test_find_late_reports_a_mismatch_instead_of_guessing():
    ls = [leaf(i, wt=100) for i in range(4)]
    s0 = make_seal(bucket=B, shard=0, seal_no=0, leaves=ls, prev_seal=b"", sealed_at_ms=1)
    assert find_late(s0, [], ls[:3], since_us=0) is None  # one deleted
    assert find_late(s0, [], ls[:3] + [leaf(7, wt=200)], since_us=0) is None  # one swapped


def test_find_late_handles_many_late_rows_without_a_wide_search():
    """Regression (PR 5 review): more than 16 recent rows made every late seal a mismatch."""
    early = [leaf(i, wt=100) for i in range(5)]
    s0 = make_seal(bucket=B, shard=0, seal_no=0, leaves=early, prev_seal=b"", sealed_at_ms=1)
    late = [leaf(100 + i, wt=5_000) for i in range(30)]
    assert find_late(s0, [], early + late, since_us=50) == late  # all of them written after the seal
    near = [leaf(200 + i, wt=900) for i in range(20)]  # written around the seal, one of them late
    s0n = make_seal(bucket=B, shard=0, seal_no=0, leaves=early + near[1:], prev_seal=b"", sealed_at_ms=1)
    assert find_late(s0n, [], early + near, since_us=50) == [near[0]]


def test_chain_links_detect_fork_and_orphan():
    a = make_seal(bucket=B, shard=0, seal_no=0, leaves=[], prev_seal=b"", sealed_at_ms=1)
    b = make_seal(bucket="2026120615", shard=0, seal_no=0, leaves=[], prev_seal=a.seal_hash, sealed_at_ms=2)
    assert failed(verify_links([a, b])) == set()
    fork = make_seal(
        bucket="2026120616", shard=0, seal_no=0, leaves=[], prev_seal=a.seal_hash, sealed_at_ms=3
    )
    assert "no_fork" in failed(verify_links([a, b, fork]))
    orphan = make_seal(
        bucket="2026120617", shard=0, seal_no=0, leaves=[], prev_seal=b"\x01" * 32, sealed_at_ms=4
    )
    assert "prev_link" in failed(verify_links([a, b, orphan]))


# ---- the sealer --------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _ingest_clock(monkeypatch):
    pin_ingest_clock(monkeypatch)


@pytest.fixture
async def world():
    store = FakeStore()
    await write_docs(store, 8)
    feed = FakeFeed(store)
    t = now_us()
    return store, feed, t


def sealer(feed, at):
    return Sealer(feed, clock=lambda: at)


async def test_seals_only_hours_closed_for_ten_minutes(world):
    store, feed, t = world
    b = bucket_of_us(t)
    rep = await sealer(feed, bucket_end_us(b) + 9 * 60_000_000).run_pass(since_us=t)
    assert rep.sealed_buckets == [] and feed.seals == {}
    rep = await sealer(feed, bucket_end_us(b) + 10 * 60_000_000).run_pass(since_us=t)
    assert rep.sealed_buckets == [b] and rep.hour_seals == 16 and rep.events_sealed == 48
    assert feed.cursors[BUCKET_CURSOR] == b
    assert rep.ok


async def test_sealed_hour_verifies_and_rerun_changes_nothing(world):
    store, feed, t = world
    b, at = bucket_of_us(t), bucket_end_us(bucket_of_us(t)) + HOUR_US
    await sealer(feed, at).run_pass(since_us=t)
    before = dict(feed.seals)
    rep = await sealer(feed, at + 60_000_000).run_pass()
    assert feed.seals == before and rep.hour_seals == 0 and rep.late_seals == 0 and rep.ok
    assert (await verify_bucket(feed, b)).ok


async def test_crash_mid_hour_resumes_without_resealing(world):
    store, feed, t = world
    b, at = bucket_of_us(t), bucket_end_us(bucket_of_us(t)) + HOUR_US
    real = feed.write_seal
    calls = 0

    async def dies_after_five(seal, *, head_cursor):
        nonlocal calls
        if calls == 5:
            raise RuntimeError("crash")
        calls += 1
        await real(seal, head_cursor=head_cursor)

    feed.write_seal = dies_after_five
    with pytest.raises(RuntimeError):
        await sealer(feed, at).run_pass(since_us=t)
    feed.write_seal = real
    first_five = {k: v for k, v in feed.seals.items()}
    rep = await sealer(feed, at).run_pass(since_us=t)
    assert rep.hour_seals == 11 and all(feed.seals[k] == v for k, v in first_five.items())
    assert (await verify_bucket(feed, b)).ok


async def test_event_visible_after_the_hour_seal_gets_a_late_seal(world):
    store, feed, t = world
    b, at = bucket_of_us(t), bucket_end_us(bucket_of_us(t)) + HOUR_US
    late = store.feed_rows[7]
    feed.hidden.add(late.event_id)
    await sealer(feed, at).run_pass(since_us=t)
    feed.hidden.clear()
    # the row becomes visible, written after the hour seal's read
    feed.tamper(late.event_id, write_us=at + 30_000_000)
    assert "all_events_sealed" in {c.name for c in (await verify_bucket(feed, b)).checks if not c.ok}
    rep = await sealer(feed, at + 60_000_000).run_pass()
    assert rep.late_seals == 1 and rep.ok
    s1 = feed.seals[(b, late.shard, 1)]
    assert s1.leaf_ids == (late.event_id,) and s1.prev_seal == feed.seals[(b, late.shard, 0)].seal_hash
    assert feed.cursors[head_cursor(late.shard)].endswith(s1.seal_hash.hex())
    assert (await verify_bucket(feed, b)).ok


async def test_altered_feed_row_is_reported_not_resealed(world):
    store, feed, t = world
    b, at = bucket_of_us(t), bucket_end_us(bucket_of_us(t)) + HOUR_US
    await sealer(feed, at).run_pass(since_us=t)
    victim = store.feed_rows[3]
    feed.tamper(victim.event_id, event_hash=b"\x07" * 32)
    rep = await sealer(feed, at + 60_000_000).run_pass()
    assert (b, victim.shard) in rep.mismatches and not rep.ok and rep.late_seals == 0
    report = await verify_bucket(feed, b)
    assert not report.ok and any(c.name == "merkle_root" and c.shard == victim.shard for c in report.checks)


async def test_seal_for_a_shard_outside_the_feed_is_reported(world):
    """Regression (PR 5 review): a seal naming shard 16 or more was never checked."""
    store, feed, t = world
    b, at = bucket_of_us(t), bucket_end_us(bucket_of_us(t)) + HOUR_US
    await sealer(feed, at).run_pass(since_us=t)
    stray = make_seal(bucket=b, shard=16, seal_no=0, leaves=[leaf(1)], prev_seal=b"", sealed_at_ms=at // 1000)
    feed.seals[(b, 16, 0)] = stray
    report = await verify_bucket(feed, b)
    assert not report.ok and any(c.name == "shard_range" and c.shard == 16 for c in report.checks)


async def test_chain_continues_across_hours(world):
    store, feed, t = world
    b = bucket_of_us(t)
    nxt_end = bucket_end_us(b) + HOUR_US
    await sealer(feed, nxt_end + HOUR_US).run_pass(since_us=t)
    s_a, s_b = feed.seals[(b, 0, 0)], feed.seals[(bucket_of_us(bucket_end_us(b)), 0, 0)]
    assert s_b.prev_seal == s_a.seal_hash and s_b.event_count == 0


async def test_hours_past_the_feed_ttl_are_reported_not_sealed():
    feed = FakeFeed(FakeStore())
    t = now_us()
    old = bucket_of_us(t - 15 * 24 * HOUR_US)
    rep = await sealer(feed, t).run_pass(since_us=bucket_start_us(old))
    assert rep.expired_buckets and rep.expired_buckets[0] == old and not rep.ok
    assert all(b not in rep.expired_buckets for b in rep.sealed_buckets)
