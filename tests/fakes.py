"""In-memory stand-ins with the same async surface as the Cassandra stores."""

import asyncio
import hashlib
import json
from collections import defaultdict
from dataclasses import replace

from mailroom_archive.core.ids import event_id_us
from mailroom_archive.core.models import StoredEvent
from mailroom_archive.core.state import Head, StateUpdate
from mailroom_archive.seal.model import Seal
from mailroom_archive.store.feed import FeedRow
from mailroom_archive.store.session import StoreUnavailable
from mailroom_archive.store.timeline import IdemRecord, TimelineStore


def _cql_us(stamp):
    """A CQL `timestamp` keeps whole milliseconds; mirror that on read-back."""
    if stamp is None:
        return None
    return int(stamp.timestamp() * 1000) * 1000


class FakeStore:
    bucket_of = staticmethod(TimelineStore.bucket_of)

    def __init__(self):
        self.rows: dict[str, dict[int, StoredEvent]] = defaultdict(dict)
        self.statics: dict[str, dict] = defaultdict(dict)
        self.idem: dict[tuple[str, str], IdemRecord] = {}
        self.feed: list[tuple[int, StoredEvent]] = []
        self.feed_rows: list[FeedRow] = []
        self.matters: dict[str, list[dict]] = defaultdict(list)
        self._fail: dict[str, int] = {}
        self._exc: dict[str, type[Exception]] = {}
        self._writes_left: int | None = None
        self._down = False

    def fail_after_writes(self, n: int) -> None:
        """Let n more write_event calls succeed, then fail every call until recover()."""
        self._writes_left = n

    def recover(self) -> None:
        self._writes_left, self._down = None, False

    def fail_next(self, method: str, times: int = 1, exc: type[Exception] = StoreUnavailable) -> None:
        self._fail[method] = times
        self._exc[method] = exc

    def _maybe_fail(self, method: str) -> None:
        if self._down:
            raise StoreUnavailable("store down")
        if self._fail.get(method, 0) > 0:
            self._fail[method] -= 1
            raise self._exc.get(method, StoreUnavailable)(f"injected failure in {method}")

    def timeline_sync(self, doc_id: str) -> list[StoredEvent]:
        return [self.rows[doc_id][s] for s in sorted(self.rows[doc_id])]

    async def get_head(self, doc_id: str) -> Head:
        self._maybe_fail("get_head")
        st = self.statics.get(doc_id)
        if not st or "head_seq" not in st:
            return Head.empty()
        ed = st.get("extracted_data")
        return Head(
            seq=st["head_seq"],
            hash=st["head_hash"],
            matter_id=st.get("matter_id"),
            doc_type=st.get("doc_type"),
            doc_subclass=st.get("doc_subclass"),
            stage=st.get("stage"),
            stage_us=_cql_us(st.get("stage_at")),
            content_sha256=st.get("content_sha256"),
            channel=st.get("channel"),
            original_filename=st.get("original_filename"),
            extracted_data=json.loads(ed) if ed else None,
            overrides=dict(st.get("overrides") or {}),
            audit_entry_hash=st.get("audit_entry_hash"),
            sim_run_id=st.get("sim_run_id"),
        )

    async def write_event(self, ev: StoredEvent, upd: StateUpdate) -> None:
        self._maybe_fail("write_event")
        if self._writes_left is not None:
            if self._writes_left == 0:
                self._down = True
                raise StoreUnavailable("store down")
            self._writes_left -= 1
        self.rows[ev.doc_id][ev.seq] = ev
        self.statics[ev.doc_id].update(upd.fields, head_seq=ev.seq, head_hash=ev.event_hash)

    async def timeline(self, doc_id: str, after_seq: int = 0, limit: int | None = None) -> list[StoredEvent]:
        evs = [e for e in self.timeline_sync(doc_id) if e.seq > after_seq]
        return evs[:limit] if limit is not None else evs

    async def get_idem(self, source: str, source_ref: str) -> IdemRecord | None:
        self._maybe_fail("get_idem")
        return self.idem.get((source, source_ref))

    async def put_idem(self, source: str, source_ref: str, rec: IdemRecord) -> None:
        self._maybe_fail("put_idem")
        self.idem[(source, source_ref)] = rec

    async def write_feed(
        self, ev: StoredEvent, *, shard16: int, channel, doc_type, stage, sim_run_id
    ) -> None:
        self._maybe_fail("write_feed")
        self.feed.append((shard16, ev))  # every call, retries included
        # a retry rewrites the same primary key (bucket, shard, event_id), as Cassandra upserts
        key = (self.bucket_of(ev.event_id), shard16, ev.event_id)
        self.feed_rows = [r for r in self.feed_rows if (r.bucket, r.shard, r.event_id) != key]
        self.feed_rows.append(
            FeedRow(
                bucket=self.bucket_of(ev.event_id),
                shard=shard16,
                event_id=ev.event_id,
                doc_id=ev.doc_id,
                seq=ev.seq,
                occurred_us=ev.occurred_us,
                kind=str(ev.kind),
                channel=channel,
                doc_type=doc_type,
                stage=stage,
                event_hash=ev.event_hash,
                sim_run_id=sim_run_id,
                write_us=event_id_us(ev.event_id),  # WRITETIME: the write follows the minting
            )
        )

    async def add_to_matter(self, matter_id, created_us, doc_id, doc_type, content_sha256) -> None:
        self._maybe_fail("add_to_matter")
        self.matters[matter_id].append({"doc_id": doc_id, "doc_type": doc_type})

    async def matter_docs(self, matter_id: str, year: int, limit: int = 500) -> list[dict]:
        return self.matters[matter_id][:limit]


class SlowFakeStore(FakeStore):
    async def write_event(self, ev, upd):
        await asyncio.sleep(0.05)
        await super().write_event(ev, upd)


class FakeBlobs:
    def __init__(self):
        self.data: dict[bytes, bytes] = {}

    def put(self, data: bytes, expected_sha256: bytes | None = None):
        self.data[hashlib.sha256(data).digest()] = data

    def get(self, sha256: bytes) -> bytes:
        return self.data[sha256]

    def exists(self, sha256: bytes) -> bool:
        return sha256 in self.data


class FakeFeed:
    """events_by_time, seals and cursors over a FakeStore's feed rows.

    `hidden` holds event ids not yet visible (a write in flight); `rows` can be edited to
    simulate a lost or altered feed row.
    """

    def __init__(self, store: FakeStore):
        self.store = store
        self.hidden: set = set()
        self.seals: dict[tuple[str, int, int], Seal] = {}
        self.cursors: dict[str, str] = {}
        self.leases: dict[str, str] = {}  # name -> owner; a test deletes one to expire it
        self.dropped: set = set()

    @property
    def rows(self) -> list[FeedRow]:
        return [
            r
            for r in self.store.feed_rows
            if r.event_id not in self.hidden and r.event_id not in self.dropped
        ]

    def tamper(self, event_id, **changes) -> None:
        self.store.feed_rows = [
            replace(r, **changes) if r.event_id == event_id else r for r in self.store.feed_rows
        ]

    async def read_feed(self, bucket, shard, *, from_us=None, to_us=None):
        lo = from_us if from_us is not None else 0
        hi = to_us if to_us is not None else 1 << 62
        out = [
            r
            for r in self.rows
            if r.bucket == bucket and r.shard == shard and lo <= event_id_us(r.event_id) <= hi
        ]
        return sorted(out, key=lambda r: (r.event_id.time, r.event_id.bytes))

    async def seals_for_bucket(self, bucket):
        return [s for (b, _, _), s in sorted(self.seals.items()) if b == bucket]

    async def seals_for_day(self, day):
        return [s for (b, _, _), s in sorted(self.seals.items()) if int(b[:8]) == day]

    async def move_head(self, name, expected, position):
        if self.cursors.get(name) != expected:  # IF position = ? (or IF NOT EXISTS)
            return False
        self.cursors[name] = position
        return True

    async def put_seal(self, seal):
        from mailroom_archive.store.feed import SealExists

        key = (seal.bucket, seal.shard, seal.seal_no)
        if key in self.seals and self.seals[key] != seal:  # IF NOT EXISTS; the same seal is a no-op
            raise SealExists(str(key))
        self.seals.setdefault(key, seal)

    async def write_seal(self, seal, *, head_cursor, expected):
        from mailroom_archive.store.feed import SealExists, head_position

        if not await self.move_head(head_cursor, expected, head_position(seal)):
            raise SealExists(f"{seal.bucket}/{seal.shard}/{seal.seal_no}: the shard's head moved")
        await self.put_seal(seal)

    async def acquire_lease(self, name, owner, ttl_s):
        if self.leases.get(name) not in (None, owner):
            return False
        self.leases[name] = owner
        return True

    async def renew_lease(self, name, owner, ttl_s):
        return self.leases.get(name) == owner

    async def release_lease(self, name, owner):
        if self.leases.get(name) == owner:
            del self.leases[name]

    async def get_cursor(self, name):
        return self.cursors.get(name)

    async def put_cursor(self, name, position):
        self.cursors[name] = position


class FakeMigrationStore:
    """In-memory MigrationStore: records statements, versions and the lock holder."""

    def __init__(self):
        self.booted = False
        self.rows: dict = {}
        self.executed: list[str] = []
        self.lock: str | None = None
        self.fail_on: str | None = None  # substring of a statement that raises
        self.lose_lock_after = None  # renewals that succeed before the lock is lost

    def bootstrap(self, statements):
        self.booted = True

    def applied(self):
        return dict(self.rows) if self.booted else {}

    def acquire_lock(self, owner, ttl_s):
        if self.lock is not None:
            return self.lock
        self.lock = owner
        return None

    def renew_lock(self, owner, ttl_s):
        if self.lose_lock_after is not None:
            if self.lose_lock_after == 0:
                self.lock = "someone-else"
            self.lose_lock_after -= 1
        return self.lock == owner

    def release_lock(self, owner):
        if self.lock == owner:
            self.lock = None

    def execute(self, statement):
        if self.fail_on and self.fail_on in statement:
            raise RuntimeError(f"injected failure on {self.fail_on}")
        self.executed.append(statement)

    def record(self, row):
        assert row.version not in self.rows
        self.rows[row.version] = row
