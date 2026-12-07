"""Verify the warehouse on its own, with no Cassandra (spec §8.3 A7, §11 `verify --warehouse`).

Runs over either output: the plain Parquet files or one Iceberg snapshot.

- **files (parquet):** every manifest entry exists with its recorded size, row count, SHA-256
  and schema; no unlisted Parquet file sits in a dataset.
- **files (iceberg):** every data file of the snapshot exists with the size and row count the
  table's manifests record, and the snapshot has no delete files.
- **events:** no `(doc_id, seq)` twice; every document's seq runs 1..n; each prev_hash is the
  previous event_hash; every payload_sha256 and event_hash recomputes from the row (the
  canonical bytes need Python: DuckDB's sha256 hashes strings, not our canonical form).
- **seals:** each seal's hash recomputes; for every sealed (hour, feed shard), the Merkle roots
  recompute from the exported events; each shard's seals form one unforked chain.
- **seals overdue:** the sealer seals every shard of every closed hour, empty ones included, and
  the exporter copies an hour's seals once the hour is exported. So a shard-hour that holds
  events but has no seal fails once the warehouse also holds a later hour, with events or only
  seals (so this one was exported in full), and the hour closed more than `SEAL_GRACE_US` ago.
  The newest exported hour is never required: the warehouse cannot tell whether it was
  exported in full. Hours before the earliest sealed hour are outside the sealer's coverage (a
  first export writes a document's whole timeline, older than the feed keeps): they are
  counted as `hours_before_seal_coverage`, not failed. A warehouse with events and no seals at
  all has no coverage to start from and fails, unless all its events are in one hour.

Events written from `doc_timeline` because their feed row was missing (`feed_backfilled`) are
not covered by any seal, unless the feed row landed after export: each choice the seals'
counts allow is tried (`_best_cover`), and a shard-hour with too many choices to search is
counted as undecided, not failed, though its seals' other checks (hashes, numbering, late seals)
still fail it.
"""

from __future__ import annotations

import json
import time
import uuid
from collections import defaultdict
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
from pydantic import BaseModel

from ..core.buckets import HOUR_US, bucket_end_us
from ..core.hashing import event_hash, sha256
from ..export.exporter import seal_from_parquet
from ..export.schema import DATASETS, file_identity, same_columns
from ..export.warehouse import MANIFEST, file_sha256
from ..seal.model import Leaf, SealCheck, verify_links, verify_shard_hour
from ..writer.shards import FEED_SHARDS

MAX_LISTED = 20
MAX_COVER_CHOICES = 4096  # choices of backfilled events _best_cover tries for one shard-hour
# the sealer settles 10 minutes after an hour closes and may run hourly; the exporter copies
# the seals on its next pass. An hour closed longer than this should have its seals here.
SEAL_GRACE_US = 2 * HOUR_US
# the checks of verify_shard_hour whose outcome depends on which backfilled events are sealed:
# the hour seal's (seal_no 0) count and root; late seals list their events by id
_CHOICE_DEPENDENT = {(0, "all_events_sealed"), (0, "merkle_root")}


class WarehouseCheck(BaseModel):
    name: str
    ok: bool
    count: int = 0
    examples: list[str] = []


class WarehouseReport(BaseModel):
    root: str
    source: str = "parquet"
    snapshot: int | None = None
    ok: bool
    files: int
    events: int
    documents: int
    seals: int
    sealed_hours: int
    events_without_feed_row: int
    checks: list[WarehouseCheck]


def _check(name: str, bad: list[str]) -> WarehouseCheck:
    return WarehouseCheck(name=name, ok=not bad, count=len(bad), examples=bad[:MAX_LISTED])


def _files(root: Path, manifest: dict) -> tuple[list[WarehouseCheck], set[str]]:
    """File checks, and the set of listed files whose data can be read and trusted."""
    missing, altered, schema = [], [], []
    for rel, f in sorted(manifest["files"].items()):
        p = root / rel
        if not p.exists():
            missing.append(rel)
            continue
        if p.stat().st_size != f["bytes"] or file_sha256(p) != f["sha256"]:
            altered.append(rel)
            continue
        try:
            s = pq.read_schema(p)
        except Exception:
            altered.append(rel)
            continue
        want_schema, want_version = DATASETS[f["dataset"]]
        if (
            file_identity(s) != (f["dataset"], f["schema_version"])
            or f["schema_version"] != want_version
            or not same_columns(s, want_schema)
            or pq.read_metadata(p).num_rows != f["rows"]
        ):
            schema.append(rel)
    unlisted = [
        p.relative_to(root).as_posix()
        for ds in DATASETS
        for p in sorted((root / ds).rglob("*.parquet"))
        if p.relative_to(root).as_posix() not in manifest["files"]
    ]
    missing += sorted(manifest.get("lost", {}))  # gone before a pass recovered the manifest
    good = set(manifest["files"]) - set(missing) - set(altered) - set(schema)
    checks = [
        _check("files_present", missing),
        _check("files_unaltered", altered),
        _check("files_schema", schema),
        _check("files_listed", unlisted),
    ]
    return checks, good


def _best_cover(seals, leaves: list[Leaf], maybe: list[Leaf], shard: int) -> tuple[list[SealCheck], bool]:
    """Check a shard-hour, deciding which backfilled events the seals cover.

    A backfilled event is sealed if its feed row landed after export, and unsealed if the row
    was lost. One a late seal lists is sealed. Of the others, exactly as many as the seals'
    event counts leave room for are sealed, and each choice of that many is tried; the hour
    passes if any choice recomputes every root. With more than MAX_COVER_CHOICES choices the
    search is not run: the hour seal's root is reported undecided (the second value), never
    failed, and the failures no choice can change are still returned.
    """
    from itertools import combinations
    from math import comb

    if not maybe:
        return verify_shard_hour(seals, leaves, shard=shard), False
    named = {i for s in seals for i in s.leaf_ids}
    base = leaves + [m for m in maybe if m.event_id in named]
    free = [m for m in maybe if m.event_id not in named]
    first = verify_shard_hour(seals, base + free, shard=shard)
    if all(c.ok for c in first):
        return first, False
    k = sum(s.event_count for s in seals) - len(base)  # how many of the free ones are sealed
    if not 0 <= k < len(free):
        return first, False  # no choice fits the counts: the roots cannot recompute
    if comb(len(free), k) > MAX_COVER_CHOICES:
        # only the hour seal's root and count depend on the choice; every other failure (a seal's
        # own hash, its numbering, a late seal's events and root) stands whichever events it holds
        kept = [c for c in first if not c.ok and (c.seal_no, c.name) not in _CHOICE_DEPENDENT]
        return [*kept, SealCheck("cover_undecided", True, shard)], True
    for keep in combinations(free, k):
        res = verify_shard_hour(seals, base + list(keep), shard=shard)
        if all(c.ok for c in res):
            return res, False
    return first, False


def _iceberg_files(root: Path, snapshot_id: int | None):
    """File checks for one Iceberg snapshot, and its readable events and seals files."""
    from ..export.iceberg import local_path, open_tables, paired_seals_snapshot, resolve_snapshot

    events, seals = open_tables(root, create=False)
    if events is None:
        raise FileNotFoundError(f"no Iceberg tables under {root}")
    snap = resolve_snapshot(events, snapshot_id=snapshot_id)
    seal_snap = paired_seals_snapshot(events, seals, snap)
    missing, altered, deletes = [], [], []
    out: dict[str, list[str]] = {"events": [], "seals": []}
    for name, table, s in (("events", events, snap), ("seals", seals, seal_snap)):
        if s is None:
            continue
        for task in table.scan(snapshot_id=s.snapshot_id).plan_files():
            f = task.file
            path = Path(local_path(f.file_path))
            if task.delete_files:
                deletes.append(path.name)
            if not path.exists():
                missing.append(path.name)
                continue
            try:
                rows = pq.read_metadata(path).num_rows
            except Exception:
                rows = -1
            if path.stat().st_size != f.file_size_in_bytes or rows != f.record_count:
                altered.append(path.name)
                continue
            out[name].append(str(path))
    checks = [
        _check("files_present", missing),
        _check("files_unaltered", altered),
        _check("no_delete_files", deletes),
    ]
    return checks, out["events"], out["seals"], (snap.snapshot_id if snap else None)


def verify_warehouse(
    root: Path, source: str = "parquet", *, snapshot_id: int | None = None, now_us: int | None = None
) -> WarehouseReport:
    """Verify one output. `now_us` (default: the wall clock) decides which hours are overdue
    for a seal."""
    root = Path(root)
    now = time.time_ns() // 1000 if now_us is None else now_us
    snap = None
    if source == "iceberg":
        checks, ev_files, seal_files, snap = _iceberg_files(root, snapshot_id)
        n_files = len(ev_files) + len(seal_files)
    elif source == "parquet":
        manifest = json.loads((root / MANIFEST).read_text())
        checks, good = _files(root, manifest)
        n_files = len(manifest["files"])
        # data checks read only files that passed the file checks; the others already failed
        ev_files = [
            str(root / r)
            for r, f in sorted(manifest["files"].items())
            if f["dataset"] == "events" and r in good
        ]
        seal_files = [
            str(root / r)
            for r, f in sorted(manifest["files"].items())
            if f["dataset"] == "seals" and r in good
        ]
    else:
        raise ValueError("source must be parquet or iceberg")

    dup, gaps, links, payload_bad, payload_gone, hash_bad = [], [], [], [], [], []
    leaves: dict[tuple[str, int], list[Leaf]] = defaultdict(list)
    # backfilled events: sealed if their feed row landed late, unsealed if it was lost
    maybe: dict[tuple[str, int], list[Leaf]] = defaultdict(list)
    n_events, docs, backfilled = 0, 0, 0
    if ev_files:
        con = duckdb.connect()
        cur = con.execute(
            "SELECT doc_id, seq, event_id, feed_shard, kind, actor, source, source_ref, occurred_us, "
            "payload, payload_ref, payload_sha256, prev_hash, event_hash, feed_backfilled, "
            "strftime(ingested_at AT TIME ZONE 'UTC', '%Y%m%d%H') AS bucket "
            "FROM read_parquet(?, hive_partitioning = false, union_by_name = true) "
            "ORDER BY doc_id, seq, feed_backfilled",
            [ev_files],
        )
        prev_doc, prev_seq, prev_hash = None, 0, ""
        while batch := cur.fetchmany(10_000):
            for r in batch:
                (
                    doc,
                    seq,
                    eid,
                    fshard,
                    kind,
                    actor,
                    ev_source,
                    sref,
                    occ,
                    payload,
                    pref,
                    psha,
                    ph,
                    eh,
                    bf,
                    bucket,
                ) = r
                n_events += 1
                if doc == prev_doc and seq == prev_seq:
                    dup.append(f"{doc}#{seq}")
                    continue
                if doc != prev_doc:
                    docs += 1
                    prev_seq, prev_hash = 0, ""
                if seq != prev_seq + 1:
                    gaps.append(f"{doc}#{seq}")
                if ph != prev_hash:
                    links.append(f"{doc}#{seq}")
                if payload is None:
                    # spilled with its blob missing at export, or dropped: nothing to hash, so
                    # the recorded digest would otherwise go unchecked
                    payload_gone.append(f"{doc}#{seq}")
                elif payload is not None and sha256(payload.encode("utf-8")).hex() != psha:
                    payload_bad.append(f"{doc}#{seq}")
                try:
                    recomputed = event_hash(
                        doc_id=doc,
                        seq=seq,
                        kind=kind,
                        occurred_us=occ,
                        actor=actor,
                        source=ev_source,
                        source_ref=sref,
                        payload_sha256=bytes.fromhex(psha),
                        prev_hash=bytes.fromhex(ph),
                    )
                except ValueError:  # a hash column that is not hex: a failed row, not a crash
                    recomputed = None
                if recomputed is None or recomputed.hex() != eh:
                    hash_bad.append(f"{doc}#{seq}")
                try:
                    leaf = Leaf(uuid.UUID(eid), bytes.fromhex(eh))
                except ValueError:  # no seal can cover it, so its hour's root check fails too
                    leaf = None
                    if not hash_bad or hash_bad[-1] != f"{doc}#{seq}":
                        hash_bad.append(f"{doc}#{seq}")
                if bf:
                    backfilled += 1
                if leaf is not None:
                    (maybe if bf else leaves)[(bucket, fshard)].append(leaf)
                prev_doc, prev_seq, prev_hash = doc, seq, eh
        con.close()
    checks += [
        _check("events_unique", dup),
        _check("seq_contiguous", gaps),
        _check("prev_link", links),
        _check("payload_hash", payload_bad),
        _check("payloads_present", payload_gone),
        _check("event_hash", hash_bad),
    ]

    seals = []
    for f in seal_files:
        seals += [seal_from_parquet(r) for r in pq.ParquetFile(f).read().to_pylist()]
    by_hour: dict[tuple[str, int], list] = defaultdict(list)
    for s in seals:
        by_hour[(s.bucket, s.shard)].append(s)
    seal_bad: list[str] = []
    undecided: list[str] = []
    for (bucket, shard), ss in sorted(by_hour.items()):
        checks_, cut_short = _best_cover(
            ss, leaves.get((bucket, shard), []), maybe.get((bucket, shard), []), shard
        )
        seal_bad += [f"{bucket}/{shard}:{c.name}" for c in checks_ if not c.ok]
        if cut_short:
            undecided.append(f"{bucket}/{shard}")
    sealed_hours = {b for b, _ in by_hour}
    # per shard: a sealed hour with one shard's seals missing leaves that shard's events unchecked
    missing = {(b, s) for (b, s) in [*leaves, *maybe] if (b, s) not in by_hour}
    # the sealer's coverage starts at the earliest sealed hour: an older hour (a document's early
    # events exported from its timeline, or traffic from before the sealer ran) cannot be sealed
    covered_from = min(sealed_hours, default=None)
    before = {(b, s) for (b, s) in missing if covered_from is not None and b < covered_from}
    # empty shard-hours are sealed and exported too, so a seal-only hour is a later exported hour
    newest = max((b for b, _ in [*leaves, *maybe, *by_hour]), default=None)
    late = {(b, s) for (b, s) in missing - before if b != newest and bucket_end_us(b) + SEAL_GRACE_US <= now}
    overdue = sorted(f"{b}/{s}" for (b, s) in late)
    unsealed = sorted(f"{b}/{s}" for (b, s) in missing - before - late)
    uncovered = sorted(f"{b}/{s}" for (b, s) in before)
    chain: list[SealCheck] = verify_links(seals) if seals else []
    stray = [f"{s.bucket}/{s.shard}:{s.seal_no}" for s in seals if not 0 <= s.shard < FEED_SHARDS]
    checks += [
        _check("seal_shards", stray),
        _check("seal_roots", seal_bad),
        _check("seal_chain", [f"shard {c.shard}:{c.name}:{c.detail}" for c in chain if not c.ok]),
        _check("seals_overdue", overdue),
        WarehouseCheck(
            name="hours_not_yet_sealed", ok=True, count=len(unsealed), examples=unsealed[:MAX_LISTED]
        ),
        WarehouseCheck(
            name="hours_before_seal_coverage", ok=True, count=len(uncovered), examples=uncovered[:MAX_LISTED]
        ),
        WarehouseCheck(
            name="seal_roots_undecided", ok=True, count=len(undecided), examples=undecided[:MAX_LISTED]
        ),
    ]
    return WarehouseReport(
        root=str(root),
        source=source,
        snapshot=snap,
        ok=all(c.ok for c in checks),
        files=n_files,
        events=n_events,
        documents=docs,
        seals=len(seals),
        sealed_hours=len(sealed_hours),
        events_without_feed_row=backfilled,
        checks=checks,
    )


def sources_agree(root: Path) -> WarehouseCheck:
    """With both outputs on, the Parquet files and the current Iceberg snapshot must hold the
    same events: the same (doc_id, seq) with the same event_hash."""
    from ..analyze.views import iceberg_state

    root = Path(root)
    manifest = json.loads((root / MANIFEST).read_text())
    pq_files = [str(root / r) for r, f in sorted(manifest["files"].items()) if f["dataset"] == "events"]
    ice_files = iceberg_state(root).events_files
    con = duckdb.connect()
    try:

        def keys(files):
            if not files:
                return set()
            return set(
                con.execute(
                    "SELECT DISTINCT doc_id, seq, event_hash FROM read_parquet(?, hive_partitioning = false)",
                    [files],
                ).fetchall()
            )

        a, b = keys(pq_files), keys(ice_files)
    finally:
        con.close()
    diff = sorted(f"{d}#{s}" for d, s, _ in a ^ b)
    return _check("parquet_iceberg_agree", diff)
