"""Seals: the record and its hash, coverage checks, late seals, chains, and the sealer's passes."""

import dataclasses
import uuid

import pytest
from analysis_data import now_us, pin_ingest_clock, write_docs
from fakes import FakeFeed, FakeStore

from mailroom_archive.core.buckets import HOUR_US, bucket_end_us, bucket_of_us, bucket_start_us
from mailroom_archive.core.hashing import sha256
from mailroom_archive.seal.model import (
    Leaf,
    find_late,
    make_seal,
    verify_bucket_links,
    verify_links,
    verify_shard_hour,
)
from mailroom_archive.seal.sealer import BUCKET_CURSOR, LEASE, Sealer, head_cursor
from mailroom_archive.store.feed import FeedRow, head_seal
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


def test_find_late_refuses_a_changed_or_deleted_late_sealed_row():
    """Regression (PR 5 review): rows named by an earlier late seal were set aside unchecked."""
    early = [leaf(i, wt=100) for i in range(3)]
    s0 = make_seal(bucket=B, shard=0, seal_no=0, leaves=early, prev_seal=b"", sealed_at_ms=1)
    first_late = leaf(9, wt=5_000)
    s1 = make_seal(bucket=B, shard=0, seal_no=1, leaves=[first_late], prev_seal=s0.seal_hash, sealed_at_ms=2)
    assert find_late(s0, [s1], early + [first_late], since_us=50) == []  # unchanged: nothing new
    changed = dataclasses.replace(first_late, event_hash=b"\x00" * 32)
    assert find_late(s0, [s1], early + [changed], since_us=50) is None
    assert find_late(s0, [s1], early, since_us=50) is None  # the late-sealed row deleted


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


async def test_a_late_seal_after_midnight_links_into_the_next_days_chain():
    """Regression (PR 5 review): a 23:00 late seal follows the next day's seals, and verify read
    only the day before and the hour's own day, so it saw a second chain root."""
    eve, morning = "2026120623", "2026120700"
    feed = FakeFeed(FakeStore())
    late = leaf(1)
    feed.store.feed_rows.append(
        FeedRow(eve, 0, late.event_id, "d", 1, 0, "k", None, None, None, late.event_hash, None)
    )
    for shard in range(16):
        s0 = make_seal(bucket=eve, shard=shard, seal_no=0, leaves=[], prev_seal=b"", sealed_at_ms=1)
        n0 = make_seal(
            bucket=morning, shard=shard, seal_no=0, leaves=[], prev_seal=s0.seal_hash, sealed_at_ms=2
        )
        feed.seals[(eve, shard, 0)], feed.seals[(morning, shard, 0)] = s0, n0
    s1 = make_seal(
        bucket=eve,
        shard=0,
        seal_no=1,
        leaves=[late],
        prev_seal=feed.seals[(morning, 0, 0)].seal_hash,
        sealed_at_ms=3,
    )
    feed.seals[(eve, 0, 1)] = s1
    assert (await verify_bucket(feed, eve)).ok
    orphan = dataclasses.replace(s1, prev_seal=b"\x01" * 32)
    assert "prev_link" in failed(verify_bucket_links(list(feed.seals.values()) + [orphan], eve))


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

    async def dies_after_five(seal, **kw):
        nonlocal calls
        if calls == 5:
            raise RuntimeError("crash")
        calls += 1
        await real(seal, **kw)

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
    assert head_seal(feed.cursors[head_cursor(late.shard)]) == s1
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


async def test_a_head_cursor_behind_the_stored_seals_is_moved_to_the_real_head(world):
    """Regression (PR 5 review): the chain head came only from the cursor, so a seal stored
    past its cursor (the order an earlier build wrote them in) made the next seal fork."""
    store, feed, t = world
    b = bucket_of_us(t)
    nxt = bucket_of_us(bucket_end_us(b))
    real = feed.write_seal

    async def seal_then_crash(seal, **kw):
        await real(seal, **kw)
        if seal.shard == 2:  # the seal is stored, its cursor is not
            feed.cursors.pop(kw["head_cursor"])
            raise RuntimeError("crash")

    feed.write_seal = seal_then_crash
    with pytest.raises(RuntimeError):
        await sealer(feed, bucket_end_us(b) + HOUR_US).run_pass(since_us=t)
    feed.write_seal = real
    rep = await sealer(feed, bucket_end_us(nxt) + HOUR_US).run_pass(since_us=t)
    assert rep.ok and rep.heads_repaired == [2] and rep.forks == []
    assert feed.seals[(nxt, 2, 0)].prev_seal == feed.seals[(b, 2, 0)].seal_hash
    assert (await verify_bucket(feed, b)).ok and (await verify_bucket(feed, nxt)).ok


async def test_a_pass_does_nothing_while_another_holds_the_lease(world):
    """Regression (PR 5 review): two passes could seal the same hours at once."""
    store, feed, t = world
    feed.leases[LEASE] = "another-pass"
    rep = await sealer(feed, bucket_end_us(bucket_of_us(t)) + HOUR_US).run_pass(since_us=t)
    assert rep.busy and not rep.ok and feed.seals == {} and BUCKET_CURSOR not in feed.cursors
    assert feed.leases[LEASE] == "another-pass"  # never released by a pass that did not take it


async def test_a_pass_stops_when_its_lease_lapses(world):
    store, feed, t = world
    b = bucket_of_us(t)

    async def lapsed(name, owner, ttl_s):
        return False

    feed.renew_lease = lapsed
    rep = await sealer(feed, bucket_end_us(b) + 2 * HOUR_US).run_pass(since_us=t)
    assert rep.lease_lost and not rep.ok and rep.sealed_buckets == [b]  # stops after the first hour
    assert feed.cursors[BUCKET_CURSOR] == b and LEASE not in feed.leases


async def test_a_seal_written_first_by_another_writer_is_kept_and_reported(world):
    """Regression (PR 5 review): a second writer replaced a stored seal."""
    store, feed, t = world
    b = bucket_of_us(t)
    theirs = make_seal(bucket=b, shard=5, seal_no=0, leaves=[], prev_seal=b"", sealed_at_ms=1)
    real_read = feed.read_feed

    async def race(bucket, shard, **kw):
        if shard == 5:  # another writer fills the key between the check and the write
            feed.seals[(b, 5, 0)] = theirs
        return await real_read(bucket, shard, **kw)

    feed.read_feed = race
    rep = await sealer(feed, bucket_end_us(b) + HOUR_US).run_pass(since_us=t)
    assert rep.conflicts == [f"{b}/5/0"] and not rep.ok
    assert feed.seals[(b, 5, 0)] is theirs and BUCKET_CURSOR not in feed.cursors


async def test_the_sealer_refuses_to_extend_a_forked_chain(world):
    store, feed, t = world
    b = bucket_of_us(t)
    nxt = bucket_of_us(bucket_end_us(b))
    await sealer(feed, bucket_end_us(b) + HOUR_US).run_pass(since_us=t)
    head = feed.seals[(b, 0, 0)].seal_hash
    for no in (1, 2):  # two seals naming one predecessor
        feed.seals[(b, 0, no)] = make_seal(
            bucket=b, shard=0, seal_no=no, leaves=[], prev_seal=head, sealed_at_ms=no
        )
    before = dict(feed.seals)
    rep = await sealer(feed, bucket_end_us(nxt) + HOUR_US).run_pass()
    assert rep.forks == [0] and not rep.ok and (nxt, 0, 0) not in feed.seals
    assert feed.seals == before and feed.cursors[BUCKET_CURSOR] == b


async def test_a_seal_cut_short_after_its_head_moved_is_inserted_from_the_cursor(world):
    """The head cursor moves first and carries the seal: a crash before the seal row is
    written loses nothing, and the next pass stores that very seal."""
    store, feed, t = world
    b = bucket_of_us(t)
    nxt = bucket_of_us(bucket_end_us(b))
    real = feed.put_seal

    async def crash_on_shard_2(seal):
        if seal.shard == 2:
            raise RuntimeError("crash")
        await real(seal)

    feed.put_seal = crash_on_shard_2
    with pytest.raises(RuntimeError):
        await sealer(feed, bucket_end_us(b) + HOUR_US).run_pass(since_us=t)
    feed.put_seal = real
    pending = head_seal(feed.cursors[head_cursor(2)])
    assert (b, 2, 0) not in feed.seals
    rep = await sealer(feed, bucket_end_us(nxt) + HOUR_US).run_pass(since_us=t)
    assert rep.ok and rep.heads_replayed == [2] and feed.seals[(b, 2, 0)] == pending
    assert feed.seals[(nxt, 2, 0)].prev_seal == pending.seal_hash
    assert (await verify_bucket(feed, b)).ok and (await verify_bucket(feed, nxt)).ok


async def test_a_pass_that_outlived_its_lease_cannot_fork_the_chain(world):
    """Regression (PR 5 review): a pass paused past its lease resumed and appended a seal
    after a head another pass had already moved on from."""
    store, feed, t = world
    b = bucket_of_us(t)
    at = bucket_end_us(b) + HOUR_US
    stale = sealer(feed, at)
    real = feed.read_feed
    paused = False

    async def pause_then_resume(bucket, shard, **kw):
        nonlocal paused
        if not paused:  # the stale pass has read its heads; its lease lapses while it is paused
            paused = True
            feed.leases.clear()
            feed.read_feed = real
            assert (await sealer(feed, at).run_pass(since_us=t)).ok
        return await real(bucket, shard, **kw)

    feed.read_feed = pause_then_resume
    rep = await stale.run_pass(since_us=t)
    assert rep.conflicts and not rep.ok
    for shard in range(16):  # one seal per predecessor: no fork
        prevs = [s.prev_seal for s in feed.seals.values() if s.shard == shard]
        assert len(prevs) == len(set(prevs))
    assert (await verify_bucket(feed, b)).ok


async def test_a_fork_behind_the_head_cursor_is_refused(world):
    """Regression (PR 5 review): only the seals past the cursor were checked, so a fork whose
    other branch the cursor named went unseen."""
    store, feed, t = world
    b = bucket_of_us(t)
    nxt = bucket_of_us(bucket_end_us(b))
    await sealer(feed, bucket_end_us(b) + HOUR_US).run_pass(since_us=t)
    h = feed.seals[(b, 0, 0)]
    other = make_seal(bucket=b, shard=0, seal_no=1, leaves=[], prev_seal=h.prev_seal, sealed_at_ms=5)
    feed.seals[(b, 0, 1)] = other  # a second seal naming the hour seal's predecessor
    rep = await sealer(feed, bucket_end_us(nxt) + HOUR_US).run_pass()
    assert rep.forks == [0] and not rep.ok and (nxt, 0, 0) not in feed.seals


async def test_a_busy_call_leaves_the_running_pass_its_lease(world):
    """Regression (PR 5 review): a second call on the same sealer replaced the owner of the
    running pass's lease, so that pass lost its lease and stopped."""
    import asyncio

    store, feed, t = world
    b = bucket_of_us(t)
    s = sealer(feed, bucket_end_us(b) + 2 * HOUR_US)
    real = feed.read_feed
    gate, second = asyncio.Event(), None

    async def wait_for_the_second_call(bucket, shard, **kw):
        nonlocal second
        if second is None:
            second = await s.run_pass(since_us=t)
            gate.set()
        await gate.wait()
        return await real(bucket, shard, **kw)

    feed.read_feed = wait_for_the_second_call
    rep = await s.run_pass(since_us=t)
    assert second.busy and rep.ok and not rep.lease_lost and len(rep.sealed_buckets) == 2
    assert LEASE not in feed.leases  # released by its holder


async def test_a_head_cursor_in_the_earlier_format_is_read(world):
    store, feed, t = world
    b = bucket_of_us(t)
    nxt = bucket_of_us(bucket_end_us(b))
    await sealer(feed, bucket_end_us(b) + HOUR_US).run_pass(since_us=t)
    s0 = feed.seals[(b, 0, 0)]
    feed.cursors[head_cursor(0)] = f"{s0.bucket}:{s0.seal_no}:{s0.seal_hash.hex()}"
    rep = await sealer(feed, bucket_end_us(nxt) + HOUR_US).run_pass()
    assert rep.ok and feed.seals[(nxt, 0, 0)].prev_seal == s0.seal_hash
    assert head_seal(feed.cursors[head_cursor(0)]).bucket != b  # rewritten in the new format
