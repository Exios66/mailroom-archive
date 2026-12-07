"""Helpers for the dojo run tests: synthetic mailroom_record stores and an in-memory run store.

Every value here is synthetic: hex document ids, token node names, no document text.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

from mailroom_record import BlobStore, EventLog, Run, seal_run

from mailroom_archive.dojo.store import (
    BATCH_ROWS,
    Absent,
    DocRow,
    EventRow,
    RunLookup,
    RunRow,
    created_time,
    document_key,
)
from mailroom_archive.store.session import StoreUnavailable

DOC_A = "a" * 64
DOC_B = "b" * 64
DOC_C = "c" * 64


def record_store(
    root: Path, run_id: str = "r1", *, backend: str = "mock", created_at: str = "2026-12-01T12:00:00Z"
) -> SimpleNamespace:
    """An empty record store under ``root`` holding one run header."""
    blobs = BlobStore(root)
    log = EventLog(root, blobs)
    log.create_run(
        Run(
            run_id=run_id,
            kind="specialist_only",
            backend=backend,
            origin="native",
            policy_name=None,
            policy_hash=None,
            prompt_set="deploy_v1",
            prompt_hashes={},
            agent_models={},
            code_version=None,
            label_snapshot_ids=[],
            document_ids=[DOC_A, DOC_B],
            caps={},
            signed_by=None,
            created_at=created_at,
            source={},
        )
    )
    return SimpleNamespace(root=root, blobs=blobs, log=log, run_id=run_id)


def append(rec: SimpleNamespace, doc_id: str, n: int, writer: str = "w0", node: str = "classify") -> None:
    with rec.log.open_writer(rec.run_id, writer) as w:
        for i in range(n):
            w.append(
                doc_id=doc_id,
                node=node,
                kind="decision",
                attempt=i % 2,
                tokens_in=10 + i,
                latency_ms=1.5 * i,
                decision={"chosen": "contract"},
                payload={"step": i},
            )


def sealed_run(
    root: Path,
    run_id: str = "r1",
    sizes: dict[str, int] | None = None,
    *,
    created_at: str = "2026-12-01T12:00:00Z",
) -> SimpleNamespace:
    """A run with one chain per document (``DOC_A``: 3, ``DOC_B``: 2 by default), sealed once."""
    rec = record_store(root, run_id, created_at=created_at)
    for doc, n in (sizes or {DOC_A: 3, DOC_B: 2}).items():
        append(rec, doc, n)
    seal_run(rec.log, run_id)
    return rec


def stored_lines(rec: SimpleNamespace) -> dict[tuple[str, int], dict]:
    """Every stored line of the run, keyed by ``(doc_id, seq)``, as the record stores it."""
    return {(s.raw["doc_id"], s.raw["seq"]): s.raw for s in rec.log.iter_stored(rec.run_id)}


class FakeRunStore:
    """``DojoRunStore``'s surface in memory, with injected outages and a row tamper hook."""

    def __init__(self):
        self.runs: dict[str, RunRow] = {}
        self.docs_: dict[str, dict[str, DocRow]] = {}
        self.events: dict[tuple[str, str], dict[int, EventRow]] = {}
        self.writes = 0
        self.fail_events_after: int | None = None  # put_events calls that succeed before an outage
        self.tamper = None  # callable(EventRow) -> EventRow | None (None drops the row)
        self.before_cas = None  # callable(store), run once before the next cas_run: a racing writer
        self.by_doc: dict[bytes, dict[str, RunLookup]] = {}  # content_sha256 -> run_id -> lookup
        self.by_day: dict[date, dict[str, RunLookup]] = {}  # day -> run_id -> lookup
        self.fail_lookups_after: int | None = None  # lookup rows written before an outage

    async def get_run(self, run_id: str) -> RunRow | None:
        return self.runs.get(run_id)

    async def cas_run(self, row: RunRow, expected) -> bool:
        if self.before_cas is not None:
            hook, self.before_cas = self.before_cas, None
            hook(self)
        current = self.runs.get(row.run_id)
        if isinstance(expected, Absent):
            if current is not None:
                return False
        elif current is None:
            return False
        elif isinstance(expected, UUID):
            if current.claim != expected:
                return False
        elif current.seal_hash != expected:
            return False
        self.writes += 1
        self.runs[row.run_id] = replace(row, problems=dict(row.problems))
        return True

    async def put_events(self, rows: list[EventRow]) -> None:
        assert len({(r.run_id, r.doc_id) for r in rows}) == 1 and len(rows) <= BATCH_ROWS
        if self.fail_events_after is not None:
            if self.fail_events_after == 0:
                raise StoreUnavailable("injected outage")
            self.fail_events_after -= 1
        self.writes += 1
        for r in rows:
            if self.tamper is not None:
                r = self.tamper(r)
                if r is None:
                    continue
            self.events.setdefault((r.run_id, r.doc_id), {})[r.seq] = r

    async def put_doc(self, row: DocRow) -> bool:
        current = self.docs_.get(row.run_id, {}).get(row.doc_id)
        if current is not None and (current.head_seq is None or current.head_seq >= row.head_seq):
            return False  # as the store's LWT: a head only moves forward
        self.writes += 1
        self.docs_.setdefault(row.run_id, {})[row.doc_id] = row
        return True

    async def docs(self, run_id: str) -> list[DocRow]:
        return list(self.docs_.get(run_id, {}).values())

    async def chain(self, run_id: str, doc_id: str) -> list[EventRow]:
        rows = self.events.get((run_id, doc_id), {})
        return [rows[s] for s in sorted(rows)]

    async def put_lookups(self, run_row: RunLookup, doc_ids) -> int:
        def write() -> None:  # one row; an injected outage can land between any two
            if self.fail_lookups_after is not None:
                if self.fail_lookups_after == 0:
                    self.fail_lookups_after = None
                    raise StoreUnavailable("injected outage")
                self.fail_lookups_after -= 1

        created = created_time(run_row.created_at)
        write()
        self.by_day.setdefault(created.date(), {})[run_row.run_id] = run_row
        n = 0
        for doc_id in sorted(set(doc_ids)):
            key = document_key(doc_id)
            if key is not None:
                write()
                self.by_doc.setdefault(key, {})[run_row.run_id] = RunLookup(
                    run_row.run_id, run_row.created_at, run_row.kind, run_row.origin
                )
                n += 1
        return n

    async def runs_for_document(self, content_sha256: bytes) -> list[RunLookup]:
        rows = self.by_doc.get(content_sha256, {}).values()
        return sorted(rows, key=lambda r: (-created_time(r.created_at).timestamp(), r.run_id))

    async def runs_on_day(self, day: date, kind: str | None = None) -> list[RunLookup]:
        rows = [r for r in self.by_day.get(day, {}).values() if kind is None or r.kind == kind]
        return sorted(rows, key=lambda r: (r.kind, -created_time(r.created_at).timestamp(), r.run_id))

    async def imported_runs(self) -> list[RunRow]:
        return [r for r in self.runs.values() if r.status == "imported"]


class ExplodingStore:
    """Any use is a test failure: proves the follower left the archive alone."""

    def __getattr__(self, name):
        raise AssertionError(f"the store was used: {name}")
