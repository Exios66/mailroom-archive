"""Ingest-hour buckets ('YYYYMMDDHH', UTC) and event ordering, shared by the feed, sealer and exporter.

A bucket is the hour an event was *written* (from its timeuuid `event_id`), not the hour it
happened, so spool replays and backfills land in the hour they reach the store (spec §6.4).
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

from .ids import event_id_us

HOUR_US = 3_600_000_000
_FMT = "%Y%m%d%H"


def bucket_of_us(us: int) -> str:
    return datetime.fromtimestamp(us // 1_000_000, tz=UTC).strftime(_FMT)


def bucket_of(event_id: uuid.UUID) -> str:
    return bucket_of_us(event_id_us(event_id))


def bucket_start_us(bucket: str) -> int:
    dt = datetime.strptime(bucket, _FMT).replace(tzinfo=UTC)
    return int(dt.timestamp()) * 1_000_000


def bucket_end_us(bucket: str) -> int:
    """Exclusive end of the hour."""
    return bucket_start_us(bucket) + HOUR_US


def next_bucket(bucket: str) -> str:
    return bucket_of_us(bucket_end_us(bucket))


def buckets_between(start_us: int, end_us: int) -> Iterator[str]:
    """Every bucket that overlaps [start_us, end_us], oldest first."""
    if end_us < start_us:
        return
    b, last = bucket_of_us(start_us), bucket_of_us(end_us)
    while True:
        yield b
        if b == last:
            return
        b = next_bucket(b)


def day_of(bucket: str) -> int:
    """yyyymmdd, the seals table's partition key."""
    return int(bucket[:8])


def date_of(bucket: str) -> str:
    """YYYY-MM-DD, the warehouse's `date=` partition."""
    return f"{bucket[:4]}-{bucket[4:6]}-{bucket[6:8]}"


def hour_of(bucket: str) -> int:
    return int(bucket[8:10])


def day_before(day: int) -> int:
    d = datetime.strptime(str(day), "%Y%m%d") - timedelta(days=1)
    return int(d.strftime("%Y%m%d"))


def day_after(day: int) -> int:
    d = datetime.strptime(str(day), "%Y%m%d") + timedelta(days=1)
    return int(d.strftime("%Y%m%d"))


def event_order(event_id: uuid.UUID) -> tuple[int, bytes]:
    """The one ordering of events inside a bucket: timeuuid timestamp, then the uuid's bytes.

    Defined here rather than taken from Cassandra's clustering order, so the sealer, the
    Cassandra verifier and the warehouse verifier order Merkle leaves identically.
    """
    return (event_id.time, event_id.bytes)


def days_between(first: int, last: int) -> list[int]:
    """Every yyyymmdd day from first to last, inclusive."""
    d, end = datetime.strptime(str(first), "%Y%m%d"), datetime.strptime(str(last), "%Y%m%d")
    out = []
    while d <= end:
        out.append(int(d.strftime("%Y%m%d")))
        d += timedelta(days=1)
    return out
