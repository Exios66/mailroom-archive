"""The ingest feed, seals and cursors as the sealer and exporter use them (spec §6.4, Q6).

Reads one `events_by_time` partition (bucket, shard) at a time, so no query fans out across
partitions or needs ALLOW FILTERING.

A seal is appended in two lightweight transactions. First the shard's head cursor moves from
the head the writer read to the new seal (`IF position = ?`), carrying the whole seal: only
one writer can move a head on from a given seal, so a writer that read a head someone has
since moved (a pass whose lease lapsed while it was paused) is refused before it writes
anything, and the chain cannot fork. Then the seal row is inserted (`IF NOT EXISTS`, never
replaced). A crash between the two leaves the seal in the head cursor; the next pass inserts
it from there, and an identical insert is a no-op. The head cursor and the sealer's lease
(one pass per keyspace) are rows of `cursors` written only by lightweight transactions.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from cassandra.cluster import Session

from ..core.ids import event_id_us
from ..seal.model import Seal, seal_from_record, seal_to_record
from .cursors import CursorStore
from .session import run

_UUID_EPOCH_OFFSET = 0x01B21DD213814000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class SealExists(RuntimeError):
    """Another writer got there first: the shard's head moved on from the head this writer
    read, or this key holds another seal. Seals are never replaced."""


def head_position(seal: Seal) -> str:
    """A shard's chain head as its cursor stores it: the whole seal, so a seal whose row
    insert was cut short can be inserted from the cursor."""
    return json.dumps(seal_to_record(seal), sort_keys=True, separators=(",", ":"))


def head_seal(position: str) -> Seal:
    return seal_from_record(json.loads(position))


def _timeuuid(ticks: int, clock_seq: int, node: int) -> uuid.UUID:
    ts = ticks + _UUID_EPOCH_OFFSET  # 100-ns ticks since the Unix epoch
    return uuid.UUID(
        fields=(
            ts & 0xFFFFFFFF,
            (ts >> 32) & 0xFFFF,
            ((ts >> 48) & 0x0FFF) | 0x1000,
            0x80 | ((clock_seq >> 8) & 0x3F),
            clock_seq & 0xFF,
            node,
        )
    )


def min_timeuuid(us: int) -> uuid.UUID:
    """Smallest timeuuid Cassandra orders at this microsecond (same bytes as minTimeuuid)."""
    return _timeuuid(us * 10, 0x0080, 0x808080808080)


def max_timeuuid(us: int) -> uuid.UUID:
    """Largest timeuuid Cassandra orders at this microsecond (same bytes as maxTimeuuid)."""
    return _timeuuid(us * 10 + 9, 0x3F7F, 0x7F7F7F7F7F7F)


def ms_of(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return (dt - _EPOCH) // timedelta(milliseconds=1)


def dt_of_ms(ms: int) -> datetime:
    return _EPOCH + timedelta(milliseconds=ms)


@dataclass(frozen=True)
class FeedRow:
    bucket: str
    shard: int
    event_id: uuid.UUID
    doc_id: str
    seq: int
    occurred_us: int
    kind: str
    channel: str | None
    doc_type: str | None
    stage: str | None
    event_hash: bytes
    sim_run_id: str | None
    write_us: int | None = None


def seal_from_row(r: dict) -> Seal:
    return Seal(
        day=r["day"],
        bucket=r["bucket"],
        shard=r["shard"],
        seal_no=r["seal_no"],
        event_count=r["event_count"],
        first_event=r["first_event"],
        last_event=r["last_event"],
        leaf_ids=tuple(r["leaf_ids"] or ()),
        merkle_root=r["merkle_root"],
        prev_seal=r["prev_seal"] or b"",
        sealed_at_ms=ms_of(r["sealed_at"]),
        seal_hash=r["seal_hash"],
    )


_SEAL_COLS = (
    "day, bucket, shard, seal_no, event_count, first_event, last_event, leaf_ids, "
    "merkle_root, prev_seal, seal_hash, sealed_at"
)


class FeedStore:
    def __init__(self, session: Session, keyspace: str):
        self.s = session
        p = session.prepare
        cols = (
            "bucket, shard, event_id, doc_id, seq, occurred_us, kind, channel, doc_type, stage, "
            "event_hash, sim_run_id, WRITETIME(doc_id) AS write_us"
        )
        self._feed = p(
            f"SELECT {cols} FROM {keyspace}.events_by_time "
            f"WHERE bucket = ? AND shard = ? AND event_id >= ? AND event_id <= ?"
        )
        self._seals_bucket = p(f"SELECT {_SEAL_COLS} FROM {keyspace}.seals WHERE day = ? AND bucket = ?")
        self._seals_day = p(f"SELECT {_SEAL_COLS} FROM {keyspace}.seals WHERE day = ?")
        self._put_seal = p(
            f"INSERT INTO {keyspace}.seals ({_SEAL_COLS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "IF NOT EXISTS"
        )
        self.cursors = CursorStore(session, keyspace)
        self._head_first = p(
            f"INSERT INTO {keyspace}.cursors (name, position, updated_at) VALUES (?, ?, ?) IF NOT EXISTS"
        )
        self._head_move = p(
            f"UPDATE {keyspace}.cursors SET position = ?, updated_at = ? WHERE name = ? IF position = ?"
        )
        self._lease_take = p(
            f"INSERT INTO {keyspace}.cursors (name, position, updated_at) VALUES (?, ?, ?) "
            "IF NOT EXISTS USING TTL ?"
        )
        self._lease_renew = p(
            f"UPDATE {keyspace}.cursors USING TTL ? SET position = ?, updated_at = ? "
            "WHERE name = ? IF position = ?"
        )
        self._lease_drop = p(f"DELETE FROM {keyspace}.cursors WHERE name = ? IF position = ?")

    # Q6, bounded on both sides by ingest time (inclusive, microseconds)
    async def read_feed(
        self, bucket: str, shard: int, *, from_us: int | None = None, to_us: int | None = None
    ) -> list[FeedRow]:
        from ..core.buckets import bucket_end_us, bucket_start_us

        lo = bucket_start_us(bucket) if from_us is None else max(from_us, bucket_start_us(bucket))
        hi = bucket_end_us(bucket) - 1 if to_us is None else min(to_us, bucket_end_us(bucket) - 1)
        if hi < lo:
            return []
        rows = await run(self.s, self._feed, (bucket, shard, min_timeuuid(lo), max_timeuuid(hi)))
        return [
            FeedRow(**r)
            for r in rows
            if lo <= event_id_us(r["event_id"]) <= hi  # exact window, whatever the uuid tie-break
        ]

    async def seals_for_bucket(self, bucket: str) -> list[Seal]:
        return [seal_from_row(r) for r in await run(self.s, self._seals_bucket, (int(bucket[:8]), bucket))]

    async def seals_for_day(self, day: int) -> list[Seal]:
        return [seal_from_row(r) for r in await run(self.s, self._seals_day, (day,))]

    async def move_head(self, name: str, expected: str | None, position: str) -> bool:
        """Move a shard's head cursor from `expected` (None: no cursor yet) to `position`, only
        if it still holds `expected`."""
        if expected is None:
            rows = await run(self.s, self._head_first, (name, position, datetime.now(UTC)))
        else:
            rows = await run(self.s, self._head_move, (position, datetime.now(UTC), name, expected))
        return bool(rows and rows[0]["[applied]"])

    async def put_seal(self, seal: Seal) -> None:
        """Insert the seal row unless its key is taken. The same seal again is a no-op (an
        insert finished from the head cursor); another seal there raises SealExists."""
        rows = await run(
            self.s,
            self._put_seal,
            (
                seal.day,
                seal.bucket,
                seal.shard,
                seal.seal_no,
                seal.event_count,
                seal.first_event,
                seal.last_event,
                list(seal.leaf_ids) or None,
                seal.merkle_root,
                seal.prev_seal,
                seal.seal_hash,
                dt_of_ms(seal.sealed_at_ms),
            ),
        )
        if rows and not rows[0]["[applied]"] and seal_from_row(rows[0]) != seal:
            raise SealExists(f"{seal.bucket}/{seal.shard}/{seal.seal_no}")

    async def write_seal(self, seal: Seal, *, head_cursor: str, expected: str | None) -> None:
        """Append a seal to its shard's chain: move the head from `expected` to it, then insert
        it. Raises SealExists, having written nothing, if the head no longer holds `expected`."""
        if not await self.move_head(head_cursor, expected, head_position(seal)):
            raise SealExists(f"{seal.bucket}/{seal.shard}/{seal.seal_no}: the shard's head moved")
        await self.put_seal(seal)

    # the sealer's lease: one pass per keyspace
    async def acquire_lease(self, name: str, owner: str, ttl_s: int) -> bool:
        rows = await run(self.s, self._lease_take, (name, owner, datetime.now(UTC), ttl_s))
        return bool(rows and rows[0]["[applied]"])

    async def renew_lease(self, name: str, owner: str, ttl_s: int) -> bool:
        rows = await run(self.s, self._lease_renew, (ttl_s, owner, datetime.now(UTC), name, owner))
        return bool(rows and rows[0]["[applied]"])

    async def release_lease(self, name: str, owner: str) -> None:
        await run(self.s, self._lease_drop, (name, owner))

    async def get_cursor(self, name: str) -> str | None:
        return await self.cursors.get(name)

    async def put_cursor(self, name: str, position: str) -> None:
        await self.cursors.put(name, position)
