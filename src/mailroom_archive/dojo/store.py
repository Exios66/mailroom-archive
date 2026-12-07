"""The dojo run tables (migration 0003_dojo_runs): runs, their documents and event chains.

Nothing here imports ``mailroom_record``: the tables hold plain values the follower maps
from the record, so the archive's core works without the ``dojo`` extra installed.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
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
