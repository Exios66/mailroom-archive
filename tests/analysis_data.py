"""Realistic archive traffic for the analysis-layer tests, written through the real ShardPool."""

from __future__ import annotations

import hashlib
import sys
import time
import uuid

from mailroom_archive.core.models import EventIn
from mailroom_archive.writer import pool as pool_module
from mailroom_archive.writer.pool import ShardPool

T0 = 1_763_650_000_000_000  # occurred_us base (2025-11-20)


def _ev(doc_id: str, n: int, kind: str, payload: dict, **kw) -> EventIn:
    return EventIn(
        doc_id=doc_id,
        kind=kind,
        actor="pipeline",
        source="test",
        source_ref=f"test:{doc_id}:{n}",
        occurred_us=T0 + n * 1_000_000,
        payload=payload,
        **kw,
    )


def doc_events(doc_id: str, i: int, *, sim_run_id: str | None = None) -> list[EventIn]:
    sha = hashlib.sha256(f"bytes-{i % 3}".encode()).hexdigest()  # some content repeats
    channel = ("upload", "gmail")[i % 2]
    doc_type = ("contract", "insurance_claim", "correspondence")[i % 3]
    kw = {"sim_run_id": sim_run_id, "matter_id": f"M-{i % 2}"}
    return [
        _ev(
            doc_id,
            1,
            "arrived",
            {"content_sha256": sha, "channel": channel, "original_filename": "f.pdf"},
            **kw,
        ),
        _ev(doc_id, 2, "stage_changed", {"from_stage": "inbox", "to_stage": "processing"}, **kw),
        _ev(
            doc_id,
            3,
            "node_visit",
            {
                "node": "classify",
                "status": "ok",
                "outcome": "done",
                "model": "m-small",
                "latency_ms": 120.5,
                "prompt_tokens": 900,
                "completion_tokens": 40,
                "cost_usd": 0.0021,
                "note": "Société Générale — §12",
            },
            **kw,
        ),
        _ev(
            doc_id,
            4,
            "stage_changed",
            {"from_stage": "processing", "to_stage": "classified", "doc_type": doc_type},
            **kw,
        ),
        _ev(
            doc_id,
            5,
            "correction",
            {
                "field_path": "doc_type",
                "old_value": doc_type,
                "new_value": "contract",
                "reason": "r",
                "reviewer": "rev",
                "origin": "archive",
            },
            **kw,
        ),
        _ev(doc_id, 6, "stage_changed", {"from_stage": "classified", "to_stage": "archived"}, **kw),
    ]


async def write_docs(
    store, n_docs: int = 6, *, blobs=None, prefix: str = "doc", sim_run_id=None
) -> list[str]:
    pool = ShardPool(store, None, shards=4, retry_delays=(0, 0, 0), blobs=blobs)
    await pool.start()
    try:
        ids = [f"{prefix}-{i}" for i in range(n_docs)]
        for i, d in enumerate(ids):
            res = await pool.submit_batch(doc_events(d, i, sim_run_id=sim_run_id))
            assert all(r.status == "written" for r in res), res
    finally:
        await pool.stop()
    return ids


_HOUR_US = 3_600_000_000
_UUID_EPOCH_OFFSET = 0x01B21DD213814000  # 100-ns ticks from 1582-10-15 to the Unix epoch
_pinned: dict | None = None  # the pinned ingest clock, while a test holds one


def pin_ingest_clock(monkeypatch) -> None:
    """Mint event ids from a test clock that starts 20 minutes into the previous UTC hour and
    moves 1 ms per event, and make `now_us` read it.

    Ingest time decides the feed hour, so tests that ran on the wall clock failed whenever their
    writes and offsets (up to 40 minutes here) crossed an hour boundary.
    """
    real = time.time_ns() // 1000
    state = {"us": real - real % _HOUR_US - _HOUR_US + 20 * 60_000_000}

    def new_event_id() -> uuid.UUID:
        state["us"] += 1000
        ticks = state["us"] * 10 + _UUID_EPOCH_OFFSET
        u = uuid.uuid1()  # clock sequence and node keep ids unique
        return uuid.UUID(
            fields=(
                ticks & 0xFFFFFFFF,
                (ticks >> 32) & 0xFFFF,
                ((ticks >> 48) & 0x0FFF) | 0x1000,
                u.clock_seq_hi_variant,
                u.clock_seq_low,
                u.node,
            )
        )

    monkeypatch.setattr(pool_module, "new_event_id", new_event_id)
    monkeypatch.setattr(sys.modules[__name__], "_pinned", state)


def advance_ingest_clock(us: int) -> None:
    """Move the pinned ingest clock forward, so the next ids are minted in a later hour."""
    assert _pinned is not None, "pin_ingest_clock first"
    _pinned["us"] += us


def now_us() -> int:
    """The pinned ingest clock, just after the last id it minted; else the wall clock."""
    if _pinned is not None:
        return _pinned["us"] + 1000
    return time.time_ns() // 1000
