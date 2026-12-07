"""The dojo run follower: copy sealed, verified mailroom_record runs into the archive.

Off unless ``MAILROOM_ARCHIVE_DOJO_RUNS_ENABLED`` is true. Off, ``sync_once`` returns at
once and reads neither the record store nor Cassandra. On, each pass lists the runs under
``<record root>/runs`` and, for each one:

1. Reads its seals (``mailroom_record.seal.list_seals``). A run whose latest seal the
   archive already imported, under the same hash, is skipped without further reads.
2. Verifies the run with ``mailroom_record.verify_run``. A pruned run is ``pruned``, a run
   that does not verify is ``refused`` with its failing problem kinds counted, and a run
   with no seal yet is ``waiting``. The seals read in step 1 come before the verify, so the
   verify covers them.
3. Refuses a run whose seals disagree with what the archive imported before (a seal at the
   same number with another hash, or fewer seals than imported): another run under the
   same id. Nothing already imported is touched.
4. Writes the run as ``importing``, then streams the stored lines (``EventLog.iter_stored``,
   the form the record hashed) into ``dojo_run_events_by_doc``, bounded by the latest seal:
   for each document, the lines up to the one whose hash the seal commits. Events written
   after that seal, and documents it does not name, wait for the next seal.
5. Reads every imported chain back from Cassandra and re-verifies it
   (``dojo.chain.check_run``). Only a clean readback marks the run ``imported``; otherwise it
   is ``mismatch`` with the problem kinds counted, and the next pass imports it again.
6. After a clean readback, and before marking the run ``imported``, records the run in the
   lookups (``dojo_runs_by_doc`` for each sealed document, ``dojo_runs_by_day``). They hold
   only header values, fixed for the run, so a write that a lost claim or a crash leaves
   behind is still true; written first, a run marked ``imported`` always has them.

Re-running a pass is safe: rows are keyed by ``(run_id, doc_id, seq)`` and rewritten with
the same values, so a pass that died part way is finished by the next. Each new seal copies
and reads back the run from its first event, not only what the seal added: simple and
self-healing, at a cost that grows with the run's length times its seals. The follower only
reads the record store: it never writes, seals, locks or repairs it.

The record calls are blocking file reads; the follower is its own process
(``mailroom-archive dojo follow``), so they run on the event loop's thread.
"""

from __future__ import annotations

import asyncio
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import structlog
from mailroom_record import BlobStore, EventLog, Seal, verify_run
from mailroom_record.hashing import canonical_json
from mailroom_record.log import CorruptLine
from mailroom_record.models import seal_hash
from mailroom_record.seal import SealCorrupt, list_seals

from ..store.session import StoreUnavailable
from .chain import check_run
from .store import ABSENT, BATCH_ROWS, DocRow, DojoRunStore, EventRow, RunRow, lookup_of

log = structlog.get_logger("mailroom_archive.dojo")


@dataclass(frozen=True)
class RunOutcome:
    """What one pass did with one run. ``events`` counts rows written in this pass."""

    run_id: str
    status: str
    detail: str | None = None
    events: int = 0


BUSY = "another follower changed this run's row; the next pass retries"


def _now() -> datetime:
    return datetime.now(UTC)


def event_row(raw: dict[str, Any]) -> EventRow:
    """One stored record line as a ``dojo_run_events_by_doc`` row. ``stored`` keeps the
    line's canonical bytes, the form its hash covers."""
    return EventRow(
        run_id=raw["run_id"],
        doc_id=raw["doc_id"],
        seq=raw["seq"],
        ts=raw["ts"],
        kind=raw["kind"],
        node=raw["node"],
        agent=raw.get("agent"),
        attempt=raw["attempt"],
        model=raw.get("model"),
        prompt_id=raw.get("prompt_id"),
        tokens_in=raw.get("tokens_in"),
        tokens_out=raw.get("tokens_out"),
        tokens_cached=raw.get("tokens_cached"),
        latency_ms=raw.get("latency_ms"),
        cause=raw.get("cause"),
        schema_version=raw["schema_version"],
        prev_hash=bytes.fromhex(raw["prev_hash"]),
        event_hash=bytes.fromhex(raw["hash"]),
        stored=canonical_json(raw),
    )


class DojoRunFollower:
    def __init__(
        self,
        store: DojoRunStore | None,
        record_root: Path | None,
        *,
        enabled: bool,
        clock: Callable[[], datetime] = _now,
    ):
        if enabled and (store is None or record_root is None):
            raise ValueError("the dojo run follower needs a store and MAILROOM_ARCHIVE_DOJO_RECORD_ROOT")
        self.enabled = enabled
        self.store = store
        self.root = Path(record_root) if record_root is not None else None
        self.clock = clock

    # --- passes ------------------------------------------------------------------------

    async def sync_once(self) -> list[RunOutcome]:
        """One pass over every run in the record store. Off: returns ``[]`` and reads nothing.

        ``StoreUnavailable`` ends the pass (the next one resumes); any other error is
        confined to its run, which is reported as ``refused``.
        """
        if not self.enabled:
            return []
        assert self.root is not None
        blobs = BlobStore(self.root)
        rlog = EventLog(self.root, blobs)
        out = []
        for run_id in self._run_ids(rlog):
            try:
                out.append(await self.sync_run(rlog, blobs, run_id))
            except StoreUnavailable:
                raise
            except Exception as e:  # noqa: BLE001 - one unreadable run must not stop the rest
                out.append(await self._set(run_id, "refused", f"unexpected {type(e).__name__}"))
        return out

    async def follow(self, interval: float, stop: asyncio.Event) -> None:
        """Run passes every ``interval`` seconds until ``stop`` is set. Logs a run only when
        its status or detail changes, or when a pass wrote events for it."""
        last: dict[str, tuple[str, str | None]] = {}
        while not stop.is_set():
            try:
                for o in await self.sync_once():
                    if o.events or last.get(o.run_id) != (o.status, o.detail):
                        log.info(
                            "dojo_run", run_id=o.run_id, status=o.status, detail=o.detail, events=o.events
                        )
                    last[o.run_id] = (o.status, o.detail)
            except StoreUnavailable as e:
                log.warning("dojo_store_unavailable", error=type(e).__name__)
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except TimeoutError:
                pass

    @staticmethod
    def _run_ids(rlog: EventLog) -> list[str]:
        runs = rlog.root / "runs"
        if not runs.is_dir():
            return []
        ids = []
        for p in sorted(runs.iterdir()):
            try:
                rlog.run_dir(p.name)  # the record's run id rule; anything else is not a run
            except ValueError:
                continue
            if p.is_dir() and (p / "run.json").is_file():
                ids.append(p.name)
        return ids

    # --- one run -----------------------------------------------------------------------

    async def sync_run(self, rlog: EventLog, blobs: BlobStore, run_id: str) -> RunOutcome:
        assert self.store is not None
        existing = await self.store.get_run(run_id)
        try:
            seals = list_seals(rlog, run_id)
        except SealCorrupt:
            seals = None  # verify names the damage below
        if (
            seals
            and existing is not None
            and existing.status == "imported"
            and existing.seal_n == seals[-1].n
            and existing.seal_hash == bytes.fromhex(seals[-1].hash)
        ):
            return RunOutcome(run_id, "imported", "already imported at this seal")
        if seals is not None and (conflict := self._conflict(existing, seals)):
            # Another run under an id the archive holds: report it, and leave the row and the
            # imported events exactly as they are.
            return RunOutcome(run_id, "refused", conflict)

        report = verify_run(rlog, blobs, run_id)
        if report.pruned_archive is not None:
            return await self._set(run_id, "pruned", "pruned in the record store; unpack it to import")
        if not report.ok:
            kinds = dict(Counter(p.kind for p in report.problems if p.fails))
            return await self._set(run_id, "refused", "does not verify", problems=kinds)
        if not seals:
            return await self._set(run_id, "waiting", "no seal yet")

        seal = seals[-1]

        if seal_hash(seal.model_dump(mode="json")) != seal.hash:
            return await self._set(run_id, "refused", f"seal {seal.n} does not re-hash in its current form")
        header = rlog.read_run(run_id)
        base = RunRow(
            run_id=run_id,
            status="importing",
            kind=header.kind,
            origin=header.origin,
            backend=header.backend,
            policy_hash=header.policy_hash,
            prompt_set=header.prompt_set,
            code_version=header.code_version,
            created_at=header.created_at,
            header=canonical_json(header.model_dump(mode="json")),
            seal_n=seal.n,
            seal_hash=bytes.fromhex(seal.hash),
            seal_event_count=seal.event_count,
            seal_documents=len(seal.doc_heads),
            seal=canonical_json(seal.model_dump(mode="json")),
            claim=uuid4(),
        )
        expected = ABSENT if existing is None else existing.seal_hash
        if not await self.store.cas_run(replace(base, checked_at=self.clock()), expected):
            return RunOutcome(run_id, "busy", BUSY)
        try:
            bounds = self._bounds(rlog, run_id, seal)
            missing = len(set(seal.doc_heads) - set(bounds))
            if missing:
                return await self._set(
                    run_id, "refused", f"{missing} sealed heads are not in the log", base=base
                )
            written = await self._copy(rlog, run_id, bounds, seal)
        except CorruptLine:
            return await self._set(run_id, "refused", "a stored line changed after verify", base=base)

        chains = await check_run(self.store, run_id, seal.doc_heads, seal.event_count)
        if not chains.ok:
            return await self._set(
                run_id,
                "mismatch",
                "imported chains do not match the seal",
                problems=chains.counts(),
                base=base,
            )
        await self.store.put_lookups(lookup_of(base), seal.doc_heads)
        now = self.clock()
        done = replace(base, status="imported", checked_at=now, imported_at=now)
        if not await self.store.cas_run(done, base.claim):
            return RunOutcome(run_id, "busy", BUSY)
        return RunOutcome(run_id, "imported", f"seal {seal.n}: {chains.events} events", written)

    @staticmethod
    def _conflict(existing: RunRow | None, seals: list[Seal]) -> str | None:
        if existing is None or existing.seal_n is None or existing.seal_hash is None:
            return None
        if existing.seal_n >= len(seals):
            return f"the archive holds seal {existing.seal_n}; the record has {len(seals)} seals"
        if bytes.fromhex(seals[existing.seal_n].hash) != existing.seal_hash:
            return f"seal {existing.seal_n} differs from the one the archive imported"
        return None

    @staticmethod
    def _bounds(rlog: EventLog, run_id: str, seal: Seal) -> dict[str, int]:
        """``doc_id -> seq`` of the line whose hash the seal commits, for every sealed document."""
        want = seal.doc_heads
        bounds: dict[str, int] = {}
        for line in rlog.iter_stored(run_id):
            doc, h = line.raw.get("doc_id"), line.raw.get("hash")
            if isinstance(doc, str) and want.get(doc) == h:
                bounds[doc] = line.raw["seq"]
        return bounds

    async def _copy(self, rlog: EventLog, run_id: str, bounds: dict[str, int], seal: Seal) -> int:
        """Stream each sealed document's lines up to its bound into the archive."""
        assert self.store is not None
        pending: dict[str, list[EventRow]] = defaultdict(list)
        counts: Counter[str] = Counter()
        written = 0
        for line in rlog.iter_stored(run_id):
            raw = line.raw
            doc = raw.get("doc_id")
            if doc not in bounds or raw["seq"] > bounds[doc]:
                continue
            pending[doc].append(event_row(raw))
            if len(pending[doc]) >= BATCH_ROWS:
                written += await self._flush(pending, counts, doc)
        for doc in list(pending):
            written += await self._flush(pending, counts, doc)
        for doc, seq in sorted(bounds.items()):
            head = bytes.fromhex(seal.doc_heads[doc])
            await self.store.put_doc(DocRow(run_id, doc, seq, head, counts[doc]))
        return written

    async def _flush(self, pending: dict[str, list[EventRow]], counts: Counter[str], doc: str) -> int:
        assert self.store is not None
        rows = pending.pop(doc, [])
        if rows:
            await self.store.put_events(rows)
            counts[doc] += len(rows)
        return len(rows)

    async def _set(
        self,
        run_id: str,
        status: str,
        detail: str,
        *,
        problems: dict[str, int] | None = None,
        base: RunRow | None = None,
    ) -> RunOutcome:
        """Record a state other than ``imported``. A run already imported keeps its row's
        seal and header (what the archive holds); only status, detail and problems change.
        ``busy`` when another follower changed the row first."""
        assert self.store is not None
        existing = await self.store.get_run(run_id)
        row = base or existing or RunRow(run_id=run_id, status=status)
        row = replace(row, status=status, detail=detail, problems=problems or {}, checked_at=self.clock())
        same = existing is not None and (existing.status, existing.detail, existing.problems) == (
            row.status,
            row.detail,
            row.problems,
        )
        if not same:
            # During an import (``base``) only that import's claim may write; otherwise the
            # seal hash this pass read.
            expected = base.claim if base is not None else ABSENT if existing is None else existing.seal_hash
            if not await self.store.cas_run(row, expected):
                return RunOutcome(run_id, "busy", BUSY)
        return RunOutcome(run_id, status, detail)
