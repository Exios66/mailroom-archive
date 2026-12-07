"""Seal verification against the live feed (spec §7.1 `GET /v1/verify/seal/{bucket}`)."""

from __future__ import annotations

from pydantic import BaseModel

from ..core.buckets import day_after, day_before, day_of
from ..seal.model import Leaf, SealCheck, verify_bucket_links, verify_shard_hour
from ..writer.shards import FEED_SHARDS


class SealCheckOut(BaseModel):
    name: str
    ok: bool
    shard: int | None = None
    seal_no: int | None = None
    detail: str | None = None


class SealVerifyReport(BaseModel):
    bucket: str
    ok: bool
    seals: int
    events: int
    checks: list[SealCheckOut]


def to_report(bucket: str, checks: list[SealCheck], seals: int, events: int) -> SealVerifyReport:
    out = [
        SealCheckOut(
            name=c.name, ok=c.ok, shard=c.shard if c.shard >= 0 else None, seal_no=c.seal_no, detail=c.detail
        )
        for c in checks
    ]
    failed = [c for c in out if not c.ok]
    return SealVerifyReport(
        bucket=bucket,
        ok=not failed,
        seals=seals,
        events=events,
        checks=failed or [c for c in out if c.ok][:1],
    )


async def verify_bucket(feed, bucket: str, shards: int = FEED_SHARDS) -> SealVerifyReport:
    """Recompute every Merkle root of one hour from `events_by_time`, check each seal's hash,
    full coverage, and that this hour's seals link into each shard's chain without a fork."""
    seals = await feed.seals_for_bucket(bucket)
    checks: list[SealCheck] = []
    events = 0
    for s in seals:
        if not 0 <= s.shard < shards:  # no feed partition exists to recompute it from
            checks.append(
                SealCheck("shard_range", False, s.shard, s.seal_no, f"feed shards are 0..{shards - 1}")
            )
    for shard in range(shards):
        rows = await feed.read_feed(bucket, shard)
        events += len(rows)
        mine = [s for s in seals if s.shard == shard]
        checks += verify_shard_hour(mine, [Leaf(r.event_id, r.event_hash) for r in rows], shard=shard)
    if seals:  # the days around this hour: a late seal of 23:00 follows the next day's seals
        day = day_of(bucket)
        nearby = []
        for d in (day_before(day), day, day_after(day)):
            nearby += await feed.seals_for_day(d)
        checks += verify_bucket_links(nearby, bucket)
    return to_report(bucket, checks, len(seals), events)
