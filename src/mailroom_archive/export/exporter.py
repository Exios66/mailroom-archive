"""The feed exporter (spec §7.5, §8.1): `events_by_time` + `doc_timeline` to the warehouse.

Writes to one or more sinks (`sinks.py`): plain Parquet, Iceberg, or both. Each pass, holding
every sink's lock:

1. **Recover and check.** Settle anything a crashed pass left behind; refuse to write into a
   dataset or table whose schema version differs from this code's.
2. **Export a window.** Each sink keeps its own watermark (`exporter.events.<sink>`). From the
   oldest of them (minus a 5-minute re-scan, for ids written slightly out of order; a sink with
   none starts where a first run does) up to `now - 2 minutes` (so in-flight writes can land),
   one ingest hour at a time. Every document the feed shows in the window is read from
   `doc_timeline`, and every event of it up to the chunk's end that a sink lacks is written,
   so a hole anywhere in a document (a failed feed write) is backfilled too. Rows are keyed by
   `(doc_id, seq)`, per sink: anything a sink already holds is skipped, so a re-run, an
   overlap, a crash or a sink catching up writes nothing twice. After each hour, every sink's
   watermark moves up to it. An event whose spilled payload the blob store cannot supply is
   not written, nor are the later events of its document; the walk stops there, and at the end
   of the pass every watermark is kept before the window that brought that document in,
   whichever step met it (the one time a watermark moves back), so each later pass retries it.
3. **Reconcile.** For every closed hour in the window and the 6 hours before it, compare the
   feed's event ids with the warehouse's, per feed shard. Feed rows the warehouse lacks (a
   row that became visible after its window) are exported on the spot and counted.
4. **Compact** closed hours written as several parts into one file sorted by `(doc_id, seq)`.
5. **Export seals** for the days the window touches, so seals verify from the warehouse alone.
   A new seal goes to a sink only once that sink holds every event the feed shows for its
   shard-hour: the exporter writes any it lacks first, and holds back the seal if it still
   cannot (`seals_withheld`).

The exporter never writes to Cassandra except its own cursors. Like the sealer, one runs per
keyspace (the sink locks enforce it per warehouse root).
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from contextlib import ExitStack
from dataclasses import asdict, dataclass, field
from typing import Any

import pyarrow as pa
import structlog

from ..core.buckets import (
    HOUR_US,
    bucket_end_us,
    bucket_of,
    bucket_of_us,
    bucket_start_us,
    buckets_between,
    day_before,
    day_of,
    days_between,
)
from ..core.ids import event_id_us
from ..core.models import StoredEvent
from ..writer.shards import FEED_SHARDS, feed_shard
from .schema import EVENTS
from .sinks import Sink

log = structlog.get_logger()

MINUTE_US = 60_000_000
SETTLE_US = 2 * MINUTE_US
RESCAN_US = 5 * MINUTE_US
RECONCILE_LOOKBACK_US = 6 * HOUR_US
FEED_TTL_US = 14 * 24 * HOUR_US
TTL_WARN_US = FEED_TTL_US - 24 * HOUR_US  # a watermark this old is a day from losing feed rows

WATERMARK = "exporter.events"  # each sink's cursor is WATERMARK.<sink name>


def watermark_cursor(sink: str) -> str:
    return f"{WATERMARK}.{sink}"


def _now_us() -> int:
    return time.time_ns() // 1000


@dataclass
class BucketReconcile:
    sink: str
    bucket: str
    feed_events: int
    warehouse_events: int
    repaired: int  # feed rows the warehouse lacked, exported by this check
    warehouse_only: int  # backfilled rows with no feed row (a lost feed write)
    unexplained: int  # warehouse rows claiming a feed row that the feed does not have

    @property
    def ok(self) -> bool:
        return self.unexplained == 0


@dataclass
class ExportReport:
    window_from_us: int | None = None
    window_to_us: int | None = None
    watermark_before: int | None = None  # the oldest sink's, or None while one has none
    watermark_after: int | None = None
    watermarks: dict[str, int | None] = field(default_factory=dict)  # each sink's, after the pass
    feed_rows: int = 0
    events_written: int = 0
    backfilled: int = 0
    already_exported: int = 0
    feed_mismatch: int = 0
    payload_missing: int = 0  # spilled payloads the blob store could not supply: not exported yet
    head_ahead: int = 0
    writes: dict[str, int] = field(default_factory=dict)  # files (parquet) or snapshots (iceberg)
    compacted_hours: int = 0
    compaction_skipped: int = 0
    seal_days: int = 0
    seals_withheld: int = 0  # new seals a sink lacks events for, even after exporting them
    ttl_risk: bool = False
    feed_expired: bool = False  # the window starts past the feed TTL: the pass refused to move on
    recovered: dict[str, dict[str, int]] = field(default_factory=dict)
    reconciled_hours: int = 0  # (hour, output) pairs compared; only non-empty ones are listed
    reconcile: list[BucketReconcile] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return (
            not self.ttl_risk
            and not self.feed_expired
            and not self.feed_mismatch
            and not self.payload_missing
            and not self.head_ahead
            and not self.seals_withheld
            and all(r.ok for r in self.reconcile)
        )

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["ok"] = self.ok
        return d


class Exporter:
    def __init__(
        self,
        feed,
        timeline,
        sinks: Sequence[Sink],
        *,
        blobs: Any | None = None,
        shards: int = FEED_SHARDS,
        settle_us: int = SETTLE_US,
        rescan_us: int = RESCAN_US,
        clock: Callable[[], int] = _now_us,
    ):
        if not sinks:
            raise ValueError("at least one sink")
        self.feed, self.timeline, self.sinks, self.blobs = feed, timeline, list(sinks), blobs
        self.shards, self.settle_us, self.rescan_us, self.clock = shards, settle_us, rescan_us, clock
        self._wm: dict[str, int | None] = {}  # each sink's watermark, as this pass moves it
        # (doc_id, seq) held back for its payload -> the start of the earliest window that
        # reached its document (its feed rows there bring the document back into a walk)
        self._missing: dict[tuple[str, int], int] = {}

    # ---- the pass ----------------------------------------------------------------------
    async def run_pass(self, *, since_us: int | None = None) -> ExportReport:
        rep = ExportReport(writes={s.name: 0 for s in self.sinks})
        self._missing = {}
        with ExitStack() as stack:
            for s in self.sinks:
                rep.recovered[s.name] = stack.enter_context(s.session())
            now = self.clock()
            cutoff = now - self.settle_us
            for s in self.sinks:
                pos = await self.feed.get_cursor(watermark_cursor(s.name))
                self._wm[s.name] = int(pos) if pos else None
            known = [w for w in self._wm.values() if w is not None]
            oldest = min(known) if known else None
            rep.watermark_before = oldest if len(known) == len(self.sinks) else None
            first_run = since_us if since_us is not None else now - FEED_TTL_US + HOUR_US
            # a sink with no watermark (new, or restored empty) replays what the feed still holds
            start = min(first_run if w is None else max(0, w - self.rescan_us) for w in self._wm.values())
            if oldest is not None and now - oldest > TTL_WARN_US:
                rep.ttl_risk = True
                log.error(
                    "archive_export_ttl_risk", watermark_us=oldest, behind_hours=(now - oldest) // HOUR_US
                )
            rep.window_from_us, rep.window_to_us = start, cutoff
            if oldest is not None and oldest - self.rescan_us < now - FEED_TTL_US:
                # feed rows older than the TTL are gone: walking on would advance a watermark
                # over events it never saw. Stop here until a person decides (docs/running.md).
                rep.feed_expired = True
                log.error(
                    "archive_export_feed_expired", watermark_us=oldest, behind_hours=(now - oldest) // HOUR_US
                )
            elif start <= cutoff:
                for b in buckets_between(start, cutoff):
                    cs, ce = max(start, bucket_start_us(b)), min(cutoff, bucket_end_us(b) - 1)
                    rows = await self._read_window(b, cs, ce)
                    rep.feed_rows += len(rows)
                    held = len(self._missing)
                    await self._export_docs(rows, cs=cs, ce=ce, rep=rep, watermark_us=ce)
                    if len(self._missing) > held:  # an event waits for its payload: stop here
                        break
                    for s in self.sinks:
                        w = self._wm[s.name]
                        if w is None or ce > w:
                            await self.feed.put_cursor(watermark_cursor(s.name), str(ce))
                            self._wm[s.name] = ce
                await self._reconcile(start, cutoff, rep)
            closed_before = now - self.settle_us - self.rescan_us - RECONCILE_LOOKBACK_US
            for s in self.sinks:
                done, skipped = s.compact(closed_before)
                rep.compacted_hours += done
                rep.compaction_skipped += skipped
            if self._missing:
                await self._hold_watermarks(rep)
            if not rep.feed_expired:
                await self._export_seals(start, cutoff, now, rep)
        rep.watermarks = dict(self._wm)
        after = [w for w in self._wm.values() if w is not None]
        rep.watermark_after = min(after) if len(after) == len(self._wm) else None
        rep.payload_missing = len(self._missing)
        log.info("archive_export_pass", **{k: v for k, v in rep.to_dict().items() if k != "reconcile"})
        return rep

    async def _hold_watermarks(self, rep: ExportReport) -> None:
        """Keep every watermark before the earliest window that reached a document holding an
        event back for its payload, whichever step met it, so each pass reads that document's
        feed rows, and so the document, again until the event is exported. This is the one move
        back a watermark makes; re-reading is a no-op for the rest. (The held event itself can
        be older than the feed: a document's whole history is exported when it is touched.)"""
        hold = min(self._missing.values()) - 1
        for s in self.sinks:
            w = self._wm[s.name]
            if w is None or w > hold:
                await self.feed.put_cursor(watermark_cursor(s.name), str(hold))
                self._wm[s.name] = hold
        log.error("archive_export_held", watermark_us=hold, events=len(self._missing))

    async def _read_window(self, bucket: str, cs: int, ce: int) -> list:
        rows = []
        for shard in range(self.shards):
            rows += await self.feed.read_feed(bucket, shard, from_us=cs, to_us=ce)
        return rows

    # ---- events ------------------------------------------------------------------------
    async def _export_docs(
        self,
        feed_rows: list,
        *,
        cs: int,
        ce: int,
        rep: ExportReport,
        watermark_us: int | None,
        only: set[str] | None = None,
    ) -> int:
        """Export every event up to `ce` of each document the rows name (or of `only`) to each
        sink that lacks it. `feed_rows` must be every feed row in [cs, ce] of those documents,
        so an event in that range without one has no feed row; for older events the feed is
        asked directly. `watermark_us` is where this write brings the sinks (recorded with an
        Iceberg snapshot), or None for a repair that moves no watermark.
        Returns how many events at least one sink took."""
        by_key = {(r.doc_id, r.seq): r for r in feed_rows}
        held_before = len(self._missing)
        docs = sorted(only if only is not None else {r.doc_id for r in feed_rows})
        if not docs:
            return 0
        done = {s.name: s.exported_keys(docs) for s in self.sinks}
        out: dict[str, dict[str, list[dict]]] = {s.name: {} for s in self.sinks}
        written = 0
        for doc_id in docs:
            # head first: the row and the head are written in one single-partition batch, so a
            # timeline read after the head sees every row up to head.seq; fewer means rows are lost
            head = await self.timeline.get_head(doc_id)
            events = await self.timeline.timeline(doc_id)
            if head.seq > (events[-1].seq if events else 0):
                rep.head_ahead += 1
                log.error("archive_export_head_ahead", doc_id=doc_id, head_seq=head.seq)
            for ev in events:
                t = event_id_us(ev.event_id)
                if t > ce:
                    continue
                lacking = [s.name for s in self.sinks if (doc_id, ev.seq) not in done[s.name]]
                if not lacking:
                    rep.already_exported += 1
                    continue
                fr = by_key.get((doc_id, ev.seq))
                if fr is None and t < cs:
                    fr = await self._feed_row(ev)
                if fr is not None and (fr.event_id != ev.event_id or fr.event_hash != ev.event_hash):
                    rep.feed_mismatch += 1
                    log.error("archive_export_feed_mismatch", doc_id=doc_id, seq=ev.seq)
                    fr = None
                if fr is None:
                    rep.backfilled += 1
                    log.warning("archive_gap_backfilled", doc_id=doc_id, seq=ev.seq)
                row = self._row(ev, fr, head)
                if row["payload"] is None and ev.payload_ref:
                    # never a row without its content: hold it, and the rest of this document,
                    # for a later pass (verify would fail a null payload for good)
                    key = (doc_id, ev.seq)
                    self._missing[key] = min(cs, self._missing.get(key, cs))
                    log.error("archive_export_payload_missing", doc_id=doc_id, seq=ev.seq)
                    break
                for name in lacking:
                    out[name].setdefault(bucket_of(ev.event_id), []).append(row)
                    done[name].add((doc_id, ev.seq))
                written += 1
        for s in self.sinks:
            by_bucket = {
                b: pa.Table.from_pylist(rows, schema=EVENTS).sort_by(
                    [("doc_id", "ascending"), ("seq", "ascending")]
                )
                for b, rows in out[s.name].items()
            }
            if not by_bucket:
                continue
            # a chunk that held an event back is not complete: its snapshot keeps the last
            # completed watermark
            done_to = watermark_us if len(self._missing) == held_before else None
            marks = [w for w in (self._wm.get(s.name), done_to) if w is not None]
            wm = max(marks) if marks else 0  # nothing completed yet for this sink
            rep.writes[s.name] += s.write_events(by_bucket, watermark_us=wm)
        rep.events_written += written
        return written

    async def _feed_row(self, ev: StoredEvent):
        t = event_id_us(ev.event_id)
        rows = await self.feed.read_feed(bucket_of(ev.event_id), feed_shard(ev.doc_id), from_us=t, to_us=t)
        return next((r for r in rows if r.event_id == ev.event_id), None)

    def _payload(self, ev: StoredEvent) -> str | None:
        if not ev.payload_ref:
            return ev.payload.decode("utf-8")
        digest = bytes.fromhex(ev.payload_ref.split("/", 1)[1])
        if self.blobs is None or not self.blobs.exists(digest):
            return None
        return self.blobs.get(digest).decode("utf-8")

    def _row(self, ev: StoredEvent, fr, head) -> dict:
        src = fr if fr is not None else head
        return {
            "doc_id": ev.doc_id,
            "seq": ev.seq,
            "event_id": str(ev.event_id),
            "feed_shard": feed_shard(ev.doc_id),
            "kind": str(ev.kind),
            "actor": ev.actor,
            "source": ev.source,
            "source_ref": ev.source_ref,
            "occurred_us": ev.occurred_us,
            "occurred_at": ev.occurred_us,
            "ingested_at": event_id_us(ev.event_id),
            "payload": self._payload(ev),
            "payload_ref": ev.payload_ref,
            "payload_sha256": ev.payload_sha256.hex(),
            "prev_hash": ev.prev_hash.hex(),
            "event_hash": ev.event_hash.hex(),
            "corrects_seq": ev.corrects_seq,
            "matter_id": head.matter_id,
            "doc_type": src.doc_type,
            "stage": src.stage,
            "channel": src.channel,
            "sim_run_id": fr.sim_run_id if fr is not None else head.sim_run_id,
            "feed_backfilled": fr is None,
        }

    # ---- reconciliation ----------------------------------------------------------------
    async def _reconcile(self, start: int, cutoff: int, rep: ExportReport) -> None:
        for b in buckets_between(start - RECONCILE_LOOKBACK_US, cutoff):
            lo, hi = bucket_start_us(b), bucket_end_us(b) - 1
            if hi > cutoff:
                continue  # only whole, closed hours
            feed = await self._read_window(b, lo, hi)
            feed_ids = {str(r.event_id) for r in feed}
            before = {s.name: s.hour_ids(b) for s in self.sinks}
            missing = {r.doc_id for r in feed for s in self.sinks if str(r.event_id) not in before[s.name]}
            if missing:
                await self._export_docs(feed, cs=lo, ce=hi, rep=rep, watermark_us=None, only=missing)
                log.warning("archive_reconcile_repaired", bucket=b, docs=len(missing))
            for s in self.sinks:
                wh = s.hour_ids(b) if missing else before[s.name]
                repaired = sum(1 for i in feed_ids if i not in before[s.name] and i in wh)
                unexplained = sum(1 for i, bf in wh.items() if i not in feed_ids and not bf)
                unexplained += sum(1 for i in feed_ids if i not in wh)
                rep.reconciled_hours += 1
                if not (feed or wh):
                    continue  # an empty hour in both: nothing worth a line in the report
                rep.reconcile.append(
                    BucketReconcile(
                        sink=s.name,
                        bucket=b,
                        feed_events=len(feed),
                        warehouse_events=len(wh),
                        repaired=repaired,
                        warehouse_only=sum(1 for i, bf in wh.items() if i not in feed_ids and bf),
                        unexplained=unexplained,
                    )
                )
                if unexplained:
                    log.error("archive_reconcile_mismatch", sink=s.name, bucket=b, unexplained=unexplained)

    # ---- seals -------------------------------------------------------------------------
    async def _export_seals(self, start: int, cutoff: int, now: int, rep: ExportReport) -> None:
        if start > cutoff:
            return
        # late seals land up to the sealer's late window after their hour: re-check a day back.
        # Hours the feed no longer holds whole are left out: their events cannot be checked.
        retained = now - FEED_TTL_US + HOUR_US
        first = day_before(day_of(bucket_of_us(max(start - RECONCILE_LOOKBACK_US, retained))))
        for day in days_between(first, day_of(bucket_of_us(cutoff))):
            seals = [
                s
                for s in await self.feed.seals_for_day(day)
                if bucket_end_us(s.bucket) - 1 <= cutoff and bucket_start_us(s.bucket) >= retained
            ]
            if not seals:
                continue
            sealed: dict[tuple[str, int], int] = {}  # events the seals of each shard-hour count
            for x in seals:
                sealed[(x.bucket, x.shard)] = sealed.get((x.bucket, x.shard), 0) + x.event_count
            changed = False
            for sink in self.sinks:
                have = sink.seal_hashes(day)
                new = [x for x in seals if x.seal_hash.hex() not in have]
                if not new:
                    continue
                # a seal goes out only with every event of its shard-hour, so a seals snapshot
                # never holds a seal for events its paired events snapshot lacks
                keys = {(x.bucket, x.shard) for x in new}
                covered = await self._cover(sink, {k: sealed[k] for k in keys}, rep)
                ready = [x for x in new if (x.bucket, x.shard) in covered]
                if len(ready) < len(new):
                    rep.seals_withheld += len(new) - len(ready)
                    log.error(
                        "archive_export_seals_withheld", sink=sink.name, day=day, seals=len(new) - len(ready)
                    )
                if ready:
                    changed |= sink.write_seals(day, ready)
            rep.seal_days += changed

    async def _cover(
        self, sink: Sink, sealed: dict[tuple[str, int], int], rep: ExportReport
    ) -> set[tuple[str, int]]:
        """The (hour, feed shard) pairs whose seals the sink can carry: the feed still holds at
        least as many rows as the seals count (fewer means rows are gone, and an empty read
        proves nothing), and the sink holds every one of them, after exporting any it lacks (a
        row that became visible after its hour was reconciled, or an hour before a first run's
        window)."""
        out: set[tuple[str, int]] = set()
        for bucket in sorted({b for b, _ in sealed}):
            lo, hi = bucket_start_us(bucket), bucket_end_us(bucket) - 1
            have = sink.hour_ids(bucket)
            for shard in sorted(s for b, s in sealed if b == bucket):
                rows = await self.feed.read_feed(bucket, shard, from_us=lo, to_us=hi)
                if len(rows) < sealed[(bucket, shard)]:
                    log.error("archive_export_seal_rows_gone", bucket=bucket, shard=shard)
                    continue
                lacking = {r.doc_id for r in rows if str(r.event_id) not in have}
                if lacking:
                    await self._export_docs(rows, cs=lo, ce=hi, rep=rep, watermark_us=None, only=lacking)
                    have = sink.hour_ids(bucket)
                if all(str(r.event_id) in have for r in rows):
                    out.add((bucket, shard))
        return out


def seal_from_parquet(r: dict):
    """A seals-dataset row back into a Seal (for verification from the warehouse)."""
    from ..seal.model import seal_from_record

    return seal_from_record(r)
