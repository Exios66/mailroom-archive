"""Re-verify a run's imported chains from the archive's own rows.

Every imported event keeps ``stored``: the record line exactly as the record hashed it. So
the archive can re-check each chain without the record store: the stored bytes are the
canonical form, they hash to the event's hash under the record's rule, each links to the one
before it from ``GENESIS``, the typed columns agree with them, and each document's last hash
and the run's event count are the ones the seal commits.

Problems name a document, a seq and a kind, never stored content.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass

from mailroom_record import GENESIS
from mailroom_record.hashing import canonical_json
from mailroom_record.models import event_hash

from .store import DojoRunStore, EventRow

# Typed columns copied from the stored line; each must equal the line's value.
_COPIED = (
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
)


@dataclass(frozen=True)
class ChainProblem:
    # documents, seq_gap, not_canonical, bad_hash, broken_link, column_mismatch, head_mismatch, count
    kind: str
    doc_id: str | None
    seq: int | None
    detail: str


@dataclass(frozen=True)
class ChainReport:
    run_id: str
    ok: bool
    documents: int
    events: int
    problems: list[ChainProblem]

    def counts(self) -> dict[str, int]:
        return dict(Counter(p.kind for p in self.problems))


def check_rows(run_id: str, doc_id: str, rows: list[EventRow], head: str | None) -> list[ChainProblem]:
    """Check one document's imported rows (in seq order) against the record's rules and
    the seal's head hash ``head`` (lowercase hex)."""
    out: list[ChainProblem] = []
    prev = GENESIS
    for i, r in enumerate(rows):
        if r.seq != i:
            out.append(ChainProblem("seq_gap", doc_id, r.seq, f"expected seq {i}"))
            return out  # every later link is off by the gap; one problem says it
        try:
            raw = json.loads(r.stored)
            canonical = canonical_json(raw) == r.stored
        except (ValueError, TypeError, RecursionError):
            out.append(ChainProblem("not_canonical", doc_id, r.seq, "stored line is not JSON"))
            return out
        if not canonical or not isinstance(raw, dict):
            out.append(ChainProblem("not_canonical", doc_id, r.seq, "stored line is not canonical JSON"))
            return out
        stored_hash = raw.get("hash")
        if event_hash(raw) != stored_hash:
            out.append(ChainProblem("bad_hash", doc_id, r.seq, "stored line does not hash to its hash"))
        if raw.get("prev_hash") != prev:
            out.append(ChainProblem("broken_link", doc_id, r.seq, "prev_hash is not the previous hash"))
        keys_ok = raw.get("run_id") == run_id and raw.get("doc_id") == doc_id and raw.get("seq") == r.seq
        cols_ok = (
            isinstance(stored_hash, str)
            and r.event_hash.hex() == stored_hash
            and r.prev_hash.hex() == raw.get("prev_hash")
            and all(getattr(r, c) == raw.get(c) for c in _COPIED)
        )
        if not (keys_ok and cols_ok):
            out.append(
                ChainProblem("column_mismatch", doc_id, r.seq, "a column differs from the stored line")
            )
        prev = stored_hash if isinstance(stored_hash, str) else ""
    last = prev if rows else None
    if last != head:
        out.append(
            ChainProblem(
                "head_mismatch", doc_id, None, f"chain ends at {len(rows)} events, not at the sealed head"
            )
        )
    return out


async def check_run(
    store: DojoRunStore, run_id: str, heads: Mapping[str, str], event_count: int
) -> ChainReport:
    """Re-verify every imported chain of ``run_id`` against a seal's ``heads`` and count."""
    problems: list[ChainProblem] = []
    listed = {d.doc_id for d in await store.docs(run_id)}
    if listed != set(heads):
        extra, missing = len(listed - set(heads)), len(set(heads) - listed)
        problems.append(
            ChainProblem("documents", None, None, f"{missing} sealed missing, {extra} not sealed")
        )
    total = 0
    for doc_id in sorted(set(heads) | listed):
        rows = await store.chain(run_id, doc_id)
        total += len(rows)
        problems += check_rows(run_id, doc_id, rows, heads.get(doc_id))
    if total != event_count:
        problems.append(
            ChainProblem("count", None, None, f"{total} events imported, seal commits {event_count}")
        )
    return ChainReport(run_id, not problems, len(heads), total, problems)
