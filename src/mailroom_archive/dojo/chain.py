"""Re-verify a run's imported chains from the archive's own rows.

Every imported event keeps ``stored``: the record line exactly as the record hashed it. So
the archive can re-check each chain without the record store: the stored bytes are the
canonical form, they hash to the event's hash under the record's rule, each links to the one
before it from ``GENESIS``, the typed columns agree with them, and each document's last hash
and the run's event count are the ones the seal commits.

``check_imported`` anchors that check on the seal the archive stored with the run: the seal
must re-hash to the run's ``seal_hash``, and its heads and count (not the archive's own
``dojo_run_docs``) are what the chains must end at. Anyone who can rewrite the run row, the
seal, every document row and every event row consistently can still forge a run; only a
comparison with the record store, or a seal hash kept elsewhere, catches that.

Problems name a document, a seq and a kind, never stored content.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass

from mailroom_record import GENESIS
from mailroom_record.hashing import canonical_json
from mailroom_record.models import event_hash, seal_hash

from .store import DojoRunStore, EventRow, RunRow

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
    # seal, doc_head, documents, seq_gap, not_canonical, bad_hash, broken_link, column_mismatch,
    # head_mismatch, count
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
            and r.event_hash is not None
            and r.prev_hash is not None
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


async def check_imported(store: DojoRunStore, run_id: str) -> tuple[RunRow, ChainReport] | None:
    """Re-verify an imported run from the archive alone, against the seal stored with it.

    Returns the run row the check read with its report, so callers describe the seal that
    was checked; ``None`` when the archive holds no imported seal for ``run_id``.
    """
    row = await store.get_run(run_id)
    if row is None or row.seal is None or row.seal_hash is None:
        return None
    try:
        seal = json.loads(row.seal)
        heads, count = dict(seal["doc_heads"]), int(seal["event_count"])
        sealed_ok = (
            isinstance(seal, dict)
            and seal_hash(seal) == seal.get("hash") == row.seal_hash.hex()
            and seal.get("run_id") == run_id
            and seal.get("n") == row.seal_n
        )
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
        unreadable = ChainProblem("seal", None, None, "stored seal is unreadable")
        return row, ChainReport(run_id, False, 0, 0, [unreadable])
    report = await check_run(store, run_id, heads, count)
    problems = list(report.problems)
    if not sealed_ok:
        problems.insert(0, ChainProblem("seal", None, None, "stored seal does not match the run's seal hash"))
    for d in await store.docs(run_id):
        if d.doc_id in heads and (d.head_hash is None or d.head_hash.hex() != heads[d.doc_id]):
            problems.append(
                ChainProblem("doc_head", d.doc_id, None, "document row head differs from the seal")
            )
    return row, ChainReport(run_id, not problems, report.documents, report.events, problems)
