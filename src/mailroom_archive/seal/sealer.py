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

One sealer runs per keyspace, as with the shard writer: the chain head of each shard is read
and written by it alone. Seals are never rewritten.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field

import structlog

from ..core.buckets import bucket_end_us, bucket_of_us, bucket_start_us, buckets_between, next_bucket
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

    @property
    def ok(self) -> bool:
        return not self.mismatches and not self.expired_buckets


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

    async def _head(self, shard: int) -> bytes:
        pos = await self.feed.get_cursor(head_cursor(shard))
        return bytes.fromhex(pos.rsplit(":", 1)[1]) if pos else b""

    async def _write(self, seal: Seal) -> None:
        await self.feed.write_seal(seal, head_cursor=head_cursor(seal.shard))

    async def run_pass(self, *, since_us: int | None = None) -> SealReport:
        """Seal closed hours from the cursor (or `since_us` on the first run), then re-check
        recent hours for late events. Safe to re-run after a crash at any point."""
        rep = SealReport()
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
        while bucket_end_us(b) + self.settle_us <= now:
            if bucket_start_us(b) < oldest_safe:
                # rows may already have expired: a seal now would certify a partial hour
                rep.expired_buckets.append(b)
                log.error("archive_seal_expired_bucket", bucket=b)
            else:
                await self._seal_bucket(b, rep)
            await self.feed.put_cursor(BUCKET_CURSOR, b)
            last, b = b, next_bucket(b)
        if last:
            start = max(now - self.late_window_us, oldest_safe)
            for rb in buckets_between(start, bucket_start_us(last)):
                await self._recheck_bucket(rb, rep)
        return rep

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
            await self._write(seal)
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
            await self._write(seal)
            rep.late_seals += 1
            rep.events_sealed += seal.event_count
            log.warning("archive_late_seal", bucket=bucket, shard=shard, events=seal.event_count)
