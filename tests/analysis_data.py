"""Realistic archive traffic for the analysis-layer tests, written through the real ShardPool."""

from __future__ import annotations

import hashlib
import time

from mailroom_archive.core.models import EventIn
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


def now_us() -> int:
    return time.time_ns() // 1000
