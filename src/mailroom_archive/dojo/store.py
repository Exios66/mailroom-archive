"""The dojo run tables: runs, their documents and event chains (migration 0003_dojo_runs),
and the lookups by document and by day (migration 0004_dojo_run_lookups).

Nothing here imports ``mailroom_record``: the tables hold plain values the follower maps
from the record, so the archive's core works without the ``dojo`` extra installed.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from uuid import UUID

from cassandra.cluster import Session
from cassandra.query import BatchStatement, BatchType

from ..store.session import run

RUN_COLUMNS = (
    "run_id",
    "status",
    "detail",
    "problems",
    "kind",
    "origin",
    "backend",
    "policy_hash",
    "prompt_set",
    "code_version",
    "created_at",
    "header",
    "seal_n",
    "seal_hash",
    "seal_event_count",
    "seal_documents",
    "seal",
    "claim",
    "checked_at",
    "imported_at",
)

EVENT_COLUMNS = (
    "run_id",
    "doc_id",
    "seq",
    "ts",
    "kind",
    "node",
    "agent",
    "attempt",
    "model",
    "prompt_id",
    "tokens_in",
    "tokens_out",
    "tokens_cached",
    "latency_ms",
    "cause",
    "schema_version",
    "prev_hash",
    "event_hash",
    "stored",
)


class Absent:
    """``cas_run``'s expectation that no ``dojo_runs`` row exists yet."""


ABSENT = Absent()

# Rows per single-partition batch: an event row is a few KB, so this stays well under
# Cassandra's batch size warning.
BATCH_ROWS = 50


@dataclass(frozen=True)
class RunRow:
    """One ``dojo_runs`` row. Hashes are raw bytes, as everywhere else in the archive."""

    run_id: str
    status: str
    detail: str | None = None
    problems: dict[str, int] = field(default_factory=dict)
    kind: str | None = None
    origin: str | None = None
    backend: str | None = None
    policy_hash: str | None = None
    prompt_set: str | None = None
    code_version: str | None = None
    created_at: str | None = None
    header: bytes | None = None
    seal_n: int | None = None
    seal_hash: bytes | None = None
    seal_event_count: int | None = None
    seal_documents: int | None = None
    seal: bytes | None = None
    claim: UUID | None = None
    checked_at: datetime | None = None
    imported_at: datetime | None = None


@dataclass(frozen=True)
class DocRow:
    run_id: str
    doc_id: str
    head_seq: int
    head_hash: bytes
    events: int


@dataclass(frozen=True)
class EventRow:
    run_id: str
    doc_id: str
    seq: int
    ts: str
    kind: str
    node: str
    agent: str | None
    attempt: int
    model: str | None
    prompt_id: str | None
    tokens_in: int | None
    tokens_out: int | None
    tokens_cached: int | None
    latency_ms: float | None
    cause: str | None
    schema_version: int
    prev_hash: bytes
    event_hash: bytes
    stored: bytes


@dataclass(frozen=True)
class RunLookup:
    """A run as the lookup tables hold it: values from its header, fixed for the run."""

    run_id: str
    created_at: str
    kind: str
    origin: str | None = None
    backend: str | None = None
    policy_hash: str | None = None
    prompt_set: str | None = None
    code_version: str | None = None


LOOKUP_COLUMNS = (
    "run_id",
    "created_at",
    "kind",
    "origin",
    "backend",
    "policy_hash",
    "prompt_set",
    "code_version",
)

_SHA256_HEX = re.compile(r"^[0-9a-f]{64}$")
_CREATED = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z$")


def lookup_of(row: RunRow) -> RunLookup:
    """The lookup values of an imported run's row. ``ValueError`` when the row has no header."""
    if row.kind is None or row.created_at is None:
        raise ValueError(f"{row.run_id}: no run header in the row")
    return RunLookup(**{c: getattr(row, c) for c in LOOKUP_COLUMNS})


def created_time(created_at: str) -> datetime:
    """A header's ``created_at`` (UTC ISO-8601 ending in Z, any fraction) as an aware datetime,
    cut to the millisecond Cassandra's ``timestamp`` keeps. Sorting by it is sorting by time;
    sorting the text is not ("12:00:05.1Z" sorts before "12:00:05Z")."""
    m = _CREATED.fullmatch(created_at)
    if m is None:
        raise ValueError("created_at must be UTC ISO-8601 ending in Z")
    whole = datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
    millis = int((m.group(2) or "0")[:3].ljust(3, "0"))
    return whole.replace(microsecond=millis * 1000)


def document_key(doc_id: str) -> bytes | None:
    """The archive's ``content_sha256`` for a record ``doc_id``, or ``None`` for an id that is
    not a document's content hash (the run-level ``_run`` chain)."""
    return bytes.fromhex(doc_id) if _SHA256_HEX.fullmatch(doc_id) else None


class DojoRunStore:
    """Async access to the three dojo run tables, through ``store.session.run``."""

    def __init__(self, session: Session, keyspace: str):
        self.s, self.ks = session, keyspace
        p = session.prepare
        self._get_run = p(f"SELECT {', '.join(RUN_COLUMNS)} FROM {keyspace}.dojo_runs WHERE run_id = ?")
        # Every dojo_runs write is a lightweight transaction (LWT and plain writes are never
        # mixed on one row). A claim is conditioned on the seal hash the writer last read, so
        # two followers never interleave two different runs under one id; the claim stores a
        # fresh token, and that import's later writes are conditioned on it, so an overlapping
        # import of the same run takes over instead of both writing the run's state.
        self._insert_run = p(
            f"INSERT INTO {keyspace}.dojo_runs ({', '.join(RUN_COLUMNS)}) "
            f"VALUES ({', '.join('?' * len(RUN_COLUMNS))}) IF NOT EXISTS"
        )
        sets = ", ".join(f"{c} = ?" for c in RUN_COLUMNS if c != "run_id")
        self._update_run = p(f"UPDATE {keyspace}.dojo_runs SET {sets} WHERE run_id = ? IF seal_hash = ?")
        self._update_claimed = p(f"UPDATE {keyspace}.dojo_runs SET {sets} WHERE run_id = ? IF claim = ?")
        # A document's head only moves forward: an import bounded by an older seal, finishing
        # after one bounded by a newer seal, must not pull the head back.
        self._insert_doc = p(
            f"INSERT INTO {keyspace}.dojo_run_docs (run_id, doc_id, head_seq, head_hash, events) "
            f"VALUES (?, ?, ?, ?, ?) IF NOT EXISTS"
        )
        self._advance_doc = p(
            f"UPDATE {keyspace}.dojo_run_docs SET head_seq = ?, head_hash = ?, events = ? "
            f"WHERE run_id = ? AND doc_id = ? IF head_seq < ?"
        )
        self._docs = p(
            f"SELECT doc_id, head_seq, head_hash, events FROM {keyspace}.dojo_run_docs WHERE run_id = ?"
        )
        self._put_event = p(
            f"INSERT INTO {keyspace}.dojo_run_events_by_doc ({', '.join(EVENT_COLUMNS)}) "
            f"VALUES ({', '.join('?' * len(EVENT_COLUMNS))})"
        )
        cols = ", ".join(c for c in EVENT_COLUMNS if c not in ("run_id", "doc_id"))
        self._chain = p(
            f"SELECT {cols} FROM {keyspace}.dojo_run_events_by_doc WHERE run_id = ? AND doc_id = ?"
        )

        # Only what a reindex needs: the lookup values and the seal (its document heads), not
        # the header blob.
        self._all_runs = p(f"SELECT status, seal, {', '.join(LOOKUP_COLUMNS)} FROM {keyspace}.dojo_runs")
        # The lookup rows hold only values fixed for a run, so these are plain upserts: a
        # repeated or late write rewrites the same values.
        self._put_by_doc = p(
            f"INSERT INTO {keyspace}.dojo_runs_by_doc "
            f"(content_sha256, created, run_id, created_at, kind, origin) VALUES (?, ?, ?, ?, ?, ?)"
        )
        day_rest = [c for c in LOOKUP_COLUMNS if c != "kind"]
        self._put_by_day = p(
            f"INSERT INTO {keyspace}.dojo_runs_by_day (day, kind, created, {', '.join(day_rest)}) "
            f"VALUES (?, ?, ?, {', '.join('?' * len(day_rest))})"
        )
        self._by_doc = p(
            f"SELECT run_id, created_at, kind, origin FROM {keyspace}.dojo_runs_by_doc "
            f"WHERE content_sha256 = ?"
        )
        day_cols = ", ".join(LOOKUP_COLUMNS)
        self._by_day = p(f"SELECT {day_cols} FROM {keyspace}.dojo_runs_by_day WHERE day = ?")
        self._by_day_kind = p(
            f"SELECT {day_cols} FROM {keyspace}.dojo_runs_by_day WHERE day = ? AND kind = ?"
        )

    async def get_run(self, run_id: str) -> RunRow | None:
        rows = await run(self.s, self._get_run, (run_id,))
        if not rows:
            return None
        r = rows[0]
        return RunRow(**{**r, "problems": dict(r["problems"] or {})})

    async def cas_run(self, row: RunRow, expected: bytes | None | Absent | UUID) -> bool:
        """Write ``row`` only if the stored row still matches ``expected``: ``ABSENT``, no row
        yet; bytes or ``None``, its ``seal_hash``; a ``UUID``, its ``claim``. Returns whether it
        was applied."""
        if isinstance(expected, Absent):
            rows = await run(self.s, self._insert_run, tuple(getattr(row, c) for c in RUN_COLUMNS))
        else:
            values = tuple(getattr(row, c) for c in RUN_COLUMNS if c != "run_id")
            stmt = self._update_claimed if isinstance(expected, UUID) else self._update_run
            rows = await run(self.s, stmt, (*values, row.run_id, expected))
        return bool(rows and rows[0].get("[applied]"))

    async def put_events(self, rows: list[EventRow]) -> None:
        """Write rows of one document; each batch stays in one partition (atomic, isolated)."""
        if len({(r.run_id, r.doc_id) for r in rows}) > 1:
            raise ValueError("put_events takes the rows of one (run_id, doc_id) partition")
        for i in range(0, len(rows), BATCH_ROWS):
            batch = BatchStatement(batch_type=BatchType.UNLOGGED)
            for r in rows[i : i + BATCH_ROWS]:
                batch.add(self._put_event, tuple(getattr(r, c) for c in EVENT_COLUMNS))
            await run(self.s, batch)

    async def put_doc(self, row: DocRow) -> bool:
        """Record a document's head unless the stored head is at the same or a later seq.
        Returns whether it was written."""
        values = (row.run_id, row.doc_id, row.head_seq, row.head_hash, row.events)
        rows = await run(self.s, self._insert_doc, values)
        if rows and rows[0].get("[applied]"):
            return True
        advance = (row.head_seq, row.head_hash, row.events, row.run_id, row.doc_id, row.head_seq)
        rows = await run(self.s, self._advance_doc, advance)
        return bool(rows and rows[0].get("[applied]"))

    async def docs(self, run_id: str) -> list[DocRow]:
        rows = await run(self.s, self._docs, (run_id,))
        return [DocRow(run_id=run_id, **r) for r in rows]

    async def chain(self, run_id: str, doc_id: str) -> list[EventRow]:
        """Every imported event of one document in one run, in seq order."""
        rows = await run(self.s, self._chain, (run_id, doc_id))
        return [EventRow(run_id=run_id, doc_id=doc_id, **r) for r in rows]

    async def put_lookups(self, run_row: RunLookup, doc_ids: Iterable[str]) -> int:
        """Record the run under its day and under each document. Returns the documents
        recorded (ids that are not content hashes are skipped)."""
        created = created_time(run_row.created_at)
        day_values = tuple(getattr(run_row, c) for c in LOOKUP_COLUMNS if c != "kind")
        await run(self.s, self._put_by_day, (created.date(), run_row.kind, created, *day_values))
        n = 0
        for doc_id in sorted(set(doc_ids)):
            key = document_key(doc_id)
            if key is None:
                continue
            values = (key, created, run_row.run_id, run_row.created_at, run_row.kind, run_row.origin)
            await run(self.s, self._put_by_doc, values)
            n += 1
        return n

    async def runs_for_document(self, content_sha256: bytes) -> list[RunLookup]:
        """Runs that imported this document, newest first."""
        return [RunLookup(**r) for r in await run(self.s, self._by_doc, (content_sha256,))]

    async def runs_on_day(self, day: date, kind: str | None = None) -> list[RunLookup]:
        """Runs created on this UTC day, by kind, newest first within a kind."""
        if kind is None:
            rows = await run(self.s, self._by_day, (day,))
        else:
            rows = await run(self.s, self._by_day_kind, (day, kind))
        return [RunLookup(**r) for r in rows]

    async def imported_runs(self) -> list[RunRow]:
        """Every run whose status is ``imported``, with only its status, seal and lookup values set.
        Reads the whole ``dojo_runs`` table: for ``dojo reindex``, not for a follower pass."""
        rows = await run(self.s, self._all_runs)
        return [RunRow(**r) for r in rows if r["status"] == "imported"]


async def with_status(store: DojoRunStore, found: list[RunLookup]) -> list[tuple[RunLookup, str | None]]:
    """Each lookup with its run's status from ``dojo_runs`` (``None`` if the row is gone).
    The lookups hold header values only. The reads run concurrently, not one round trip
    after another."""
    rows = await asyncio.gather(*(store.get_run(r.run_id) for r in found))
    return [(r, row.status if row is not None else None) for r, row in zip(found, rows, strict=True)]


def sealed_documents(row: RunRow) -> list[str]:
    """The documents the seal stored with an imported row commits. ``ValueError`` when the row
    holds no readable seal."""
    try:
        heads = json.loads(row.seal or b"")["doc_heads"]
    except (ValueError, KeyError, TypeError):
        raise ValueError(f"{row.run_id}: no readable seal in the row") from None
    if not isinstance(heads, dict):
        raise ValueError(f"{row.run_id}: no readable seal in the row")
    return list(heads)


async def reindex(store: DojoRunStore) -> tuple[int, int, int]:
    """Write the lookup rows of every imported run from what the archive holds. For runs
    imported before migration 0004; safe to repeat. Each run's documents come from the seal
    stored with its ``imported`` row, not from ``dojo_run_docs``, which a later import of the
    run may be rewriting before its readback fails. A row with no run header or no readable
    seal (never written by the follower) is skipped, not fatal.
    Returns ``(runs, documents, skipped)``."""
    runs = docs = skipped = 0
    for row in await store.imported_runs():
        try:
            lookup, doc_ids = lookup_of(row), sealed_documents(row)
        except ValueError:
            skipped += 1
            continue
        docs += await store.put_lookups(lookup, doc_ids)
        runs += 1
    return runs, docs, skipped
