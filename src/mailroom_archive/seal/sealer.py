"""The hourly sealer (spec §6.4 `seals`, §5.1).

Each pass:

1. Seals every hour that closed at least `settle` ago (default 10 minutes) and has no hour seal
   yet: for each of the 16 feed shards, a Merkle root over that shard-hour's event hashes,
   chained to the shard's previous seal. Empty shard-hours are sealed too (event_count 0), so
   "nothing was written" is as provable as "these events were written".
2. Re-checks the hours sealed within `late_window` (default 6 hours). Events that became
   visible after the hour seal (a write in flight at the boundary, or a redelivery that reuses
   its original event_id) get a late seal (seal_no 1, 2, ...) that lists their ids. A shard-hour
   that no longer matches its seals is reported, never re-sealed.

One pass runs per keyspace at a time: a pass takes a lease (a lightweight-transaction row with
a TTL, renewed as it goes) and stops if it cannot. Seals are never rewritten: each is written
only if its key is free, so even a pass that outlived its lease cannot replace one.

Each shard's chain head is a cursor written after its seal, so after a crash between the two
the cursor can name the seal before the newest one. A pass therefore starts from the cursor
and follows the stored seals that chain from it to the real head (repairing the cursor), and
refuses to seal a shard whose stored seals fork.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field

import structlog

from ..core.buckets import (
    bucket_end_us,
    bucket_of_us,
    bucket_start_us,
    buckets_between,
    day_of,
    days_between,
    next_bucket,
)
from ..store.feed import SealExists, head_position
from ..writer.shards import FEED_SHARDS
from .model import Leaf, Seal, find_late, make_seal

log = structlog.get_logger()

MINUTE_US = 60_000_000
SETTLE_US = 10 * MINUTE_US
LATE_WINDOW_US = 6 * 60 * MINUTE_US
FEED_TTL_US = 14 * 24 * 60 * MINUTE_US
# a row whose WRITETIME is this close before the hour seal's read may still have been in flight
IN_FLIGHT_US = MINUTE_US

BUCKET_CURSOR = "sealer.bucket"
LEASE = "sealer.lease"
LEASE_TTL_S = 600  # renewed after every hour sealed or re-checked


def head_cursor(shard: int) -> str:
    return f"sealer.shard.{shard:02d}"


@dataclass
class SealReport:
    sealed_buckets: list[str] = field(default_factory=list)
    hour_seals: int = 0
    late_seals: int = 0
    events_sealed: int = 0
    mismatches: list[tuple[str, int]] = field(default_factory=list)  # (bucket, shard)
    expired_buckets: list[str] = field(default_factory=list)
    busy: bool = False  # another pass holds the lease: this one did nothing
    lease_lost: bool = False  # the lease lapsed mid-pass: this one stopped
    conflicts: list[str] = field(default_factory=list)  # seal keys another writer filled first
    forks: list[int] = field(default_factory=list)  # shards whose stored seals fork
    heads_repaired: list[int] = field(default_factory=list)  # shards whose cursor lagged its seals

    @property
    def ok(self) -> bool:
        return not (
            self.mismatches
            or self.expired_buckets
            or self.busy
            or self.lease_lost
            or self.conflicts
            or self.forks
        )


class _Stop(Exception):
    """End the pass early: the lease is gone, or another writer got there first."""


def _now_us() -> int:
    return time.time_ns() // 1000


class Sealer:
    def __init__(
        self,
        feed,
        *,
        shards: int = FEED_SHARDS,
        settle_us: int = SETTLE_US,
        late_window_us: int = LATE_WINDOW_US,
        clock: Callable[[], int] = _now_us,
    ):
        self.feed, self.shards, self.clock = feed, shards, clock
        self.settle_us, self.late_window_us = settle_us, late_window_us
        self.heads: dict[int, bytes] = {}
        self.owner = ""

    async def _head(self, shard: int) -> bytes:
        return self.heads[shard]

    async def _write(self, seal: Seal, rep: SealReport) -> None:
        if seal.shard in rep.forks:
            raise _Stop()
        try:
            await self.feed.write_seal(seal, head_cursor=head_cursor(seal.shard))
        except SealExists:
            rep.conflicts.append(f"{seal.bucket}/{seal.shard}/{seal.seal_no}")
            log.error("archive_seal_conflict", bucket=seal.bucket, shard=seal.shard, seal_no=seal.seal_no)
            raise _Stop() from None
        self.heads[seal.shard] = seal.seal_hash

    async def _renew(self, rep: SealReport) -> None:
        if not await self.feed.renew_lease(LEASE, self.owner, LEASE_TTL_S):
            rep.lease_lost = True
            log.error("archive_seal_lease_lost")
            raise _Stop()

    async def _load_heads(self, first_bucket: str, now: int, rep: SealReport) -> None:
        """Each shard's real chain head: its cursor, then every stored seal that chains on from
        it (a cursor write lost to a crash after its seal). A late seal can be written for an
        hour older than the cursor's, so the seals read reach back over the late window."""
        cursors = {shard: await self.feed.get_cursor(head_cursor(shard)) for shard in range(self.shards)}
        firsts = [pos.split(":", 1)[0] for pos in cursors.values() if pos]
        firsts += [first_bucket, bucket_of_us(now - self.late_window_us - self.settle_us)]
        seals = []
        for day in days_between(day_of(min(firsts)), day_of(bucket_of_us(now))):
            seals += await self.feed.seals_for_day(day)
        for shard, pos in cursors.items():
            head = bytes.fromhex(pos.rsplit(":", 1)[1]) if pos else b""
            nexts: dict[bytes, list[Seal]] = {}
            for x in seals:
                if x.shard == shard:
                    nexts.setdefault(x.prev_seal, []).append(x)
            tip = None
            while nexts.get(head):
                if len(nexts[head]) > 1:  # two seals name one predecessor: never seal on a fork
                    rep.forks.append(shard)
                    log.error("archive_seal_chain_fork", shard=shard)
                    break
                tip = nexts[head][0]
                head = tip.seal_hash
            self.heads[shard] = head
            if tip is not None and shard not in rep.forks:
                rep.heads_repaired.append(shard)
                log.warning("archive_seal_head_repaired", shard=shard, head=head_position(tip))
                await self.feed.put_cursor(head_cursor(shard), head_position(tip))

    async def run_pass(self, *, since_us: int | None = None) -> SealReport:
        """Seal closed hours from the cursor (or `since_us` on the first run), then re-check
        recent hours for late events. Safe to re-run after a crash at any point; a pass that
        finds another one running does nothing and reports `busy`."""
        rep = SealReport()
        self.owner = uuid.uuid4().hex
        if not await self.feed.acquire_lease(LEASE, self.owner, LEASE_TTL_S):
            rep.busy = True
            log.error("archive_seal_busy")
            return rep
        try:
            await self._pass(rep, since_us)
        except _Stop:
            pass
        finally:
            await self.feed.release_lease(LEASE, self.owner)
        return rep

    async def _pass(self, rep: SealReport, since_us: int | None) -> None:
        now = self.clock()
        # hours starting before this may have lost rows to the feed's 14-day TTL
        oldest_safe = now - FEED_TTL_US + 60 * MINUTE_US
        last = await self.feed.get_cursor(BUCKET_CURSOR)
        if last:
            b = next_bucket(last)
        elif since_us is not None:
            b = bucket_of_us(since_us)
        else:  # first run: as far back as the feed still holds whole hours
            b = next_bucket(bucket_of_us(oldest_safe))
        await self._load_heads(b, now, rep)
        while bucket_end_us(b) + self.settle_us <= now:
            if bucket_start_us(b) < oldest_safe:
                # rows may already have expired: a seal now would certify a partial hour
                rep.expired_buckets.append(b)
                log.error("archive_seal_expired_bucket", bucket=b)
            else:
                await self._seal_bucket(b, rep)
            await self.feed.put_cursor(BUCKET_CURSOR, b)
            await self._renew(rep)
            last, b = b, next_bucket(b)
        if last:
            start = max(now - self.late_window_us, oldest_safe)
            for rb in buckets_between(start, bucket_start_us(last)):
                await self._recheck_bucket(rb, rep)
                await self._renew(rep)

    async def _seal_bucket(self, bucket: str, rep: SealReport) -> None:
        have = {s.shard for s in await self.feed.seals_for_bucket(bucket) if s.seal_no == 0}
        for shard in range(self.shards):
            if shard in have:  # sealed before a crash
                continue
            read_at_ms = self.clock() // 1000  # before the read: anything written later is late
            rows = await self.feed.read_feed(bucket, shard)
            seal = make_seal(
                bucket=bucket,
                shard=shard,
                seal_no=0,
                leaves=[Leaf(r.event_id, r.event_hash, r.write_us) for r in rows],
                prev_seal=await self._head(shard),
                sealed_at_ms=read_at_ms,
            )
            await self._write(seal, rep)
            rep.hour_seals += 1
            rep.events_sealed += seal.event_count
        rep.sealed_buckets.append(bucket)
        log.info("archive_sealed", bucket=bucket)

    async def _recheck_bucket(self, bucket: str, rep: SealReport) -> None:
        by_shard: dict[int, list[Seal]] = {}
        for s in await self.feed.seals_for_bucket(bucket):
            by_shard.setdefault(s.shard, []).append(s)
        for shard, seals in sorted(by_shard.items()):
            seal0 = next((s for s in seals if s.seal_no == 0), None)
            if seal0 is None:
                continue
            late = [s for s in seals if s.seal_no > 0]
            rows = await self.feed.read_feed(bucket, shard)
            leaves = [Leaf(r.event_id, r.event_hash, r.write_us) for r in rows]
            found = find_late(seal0, late, leaves, since_us=seal0.sealed_at_ms * 1000 - IN_FLIGHT_US)
            if found is None:
                rep.mismatches.append((bucket, shard))
                log.error("archive_seal_mismatch", bucket=bucket, shard=shard)
                continue
            if not found:
                continue
            seal = make_seal(
                bucket=bucket,
                shard=shard,
                seal_no=max(s.seal_no for s in seals) + 1,
                leaves=found,
                prev_seal=await self._head(shard),
                sealed_at_ms=self.clock() // 1000,
            )
            await self._write(seal, rep)
            rep.late_seals += 1
            rep.events_sealed += seal.event_count
            log.warning("archive_late_seal", bucket=bucket, shard=shard, events=seal.event_count)
