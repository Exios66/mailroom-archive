"""Seal records, their hash, and verification of one feed shard-hour against its seals.

Pure functions over plain values, so the same check runs against Cassandra (`events_by_time`
and `seals`) and against the Parquet warehouse (`events` and `seals` datasets).
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field

from ..core.buckets import event_order
from ..core.canonical import canonical_bytes
from ..core.hashing import sha256
from .merkle import merkle_root

SEAL_VERSION = "s1"
# subsets find_late may try when WRITETIME alone does not name the late rows (each costs a root)
MAX_LATE_COMBINATIONS = 4096


@dataclass(frozen=True)
class Leaf:
    """One feed row as the sealer sees it."""

    event_id: uuid.UUID
    event_hash: bytes
    write_us: int | None = None  # Cassandra WRITETIME; only the sealer uses it


@dataclass(frozen=True)
class Seal:
    day: int
    bucket: str
    shard: int
    seal_no: int
    event_count: int
    first_event: uuid.UUID | None
    last_event: uuid.UUID | None
    leaf_ids: tuple[uuid.UUID, ...]  # empty on the hour seal (seal_no 0)
    merkle_root: bytes
    prev_seal: bytes  # b"" for a shard's first seal
    sealed_at_ms: int
    seal_hash: bytes = field(default=b"")


def seal_hash(s: Seal) -> bytes:
    """SHA-256 over the canonical JSON of every field but the hash itself."""
    return sha256(
        canonical_bytes(
            {
                "seal_version": SEAL_VERSION,
                "day": s.day,
                "bucket": s.bucket,
                "shard": s.shard,
                "seal_no": s.seal_no,
                "event_count": s.event_count,
                "first_event": str(s.first_event) if s.first_event else "",
                "last_event": str(s.last_event) if s.last_event else "",
                "leaf_ids": [str(i) for i in s.leaf_ids],
                "merkle_root": s.merkle_root.hex(),
                "prev_seal": s.prev_seal.hex(),
                "sealed_at_ms": s.sealed_at_ms,
            }
        )
    )


def ordered(leaves: Iterable[Leaf]) -> list[Leaf]:
    return sorted(leaves, key=lambda leaf: event_order(leaf.event_id))


def seal_to_record(s: Seal) -> dict:
    """A seal as plain text and numbers: the warehouse's `seals` row, and the pending seal a
    shard's head cursor carries."""
    return {
        "bucket": s.bucket,
        "shard": s.shard,
        "seal_no": s.seal_no,
        "event_count": s.event_count,
        "first_event": str(s.first_event) if s.first_event else None,
        "last_event": str(s.last_event) if s.last_event else None,
        "leaf_ids": [str(i) for i in s.leaf_ids],
        "merkle_root": s.merkle_root.hex(),
        "prev_seal": s.prev_seal.hex(),
        "seal_hash": s.seal_hash.hex(),
        "sealed_at_ms": s.sealed_at_ms,
    }


def seal_from_record(r: dict) -> Seal:
    return Seal(
        day=int(r["bucket"][:8]),
        bucket=r["bucket"],
        shard=r["shard"],
        seal_no=r["seal_no"],
        event_count=r["event_count"],
        first_event=uuid.UUID(r["first_event"]) if r["first_event"] else None,
        last_event=uuid.UUID(r["last_event"]) if r["last_event"] else None,
        leaf_ids=tuple(uuid.UUID(i) for i in r["leaf_ids"]),
        merkle_root=bytes.fromhex(r["merkle_root"]),
        prev_seal=bytes.fromhex(r["prev_seal"]),
        sealed_at_ms=r["sealed_at_ms"],
        seal_hash=bytes.fromhex(r["seal_hash"]),
    )


def make_seal(
    *, bucket: str, shard: int, seal_no: int, leaves: Sequence[Leaf], prev_seal: bytes, sealed_at_ms: int
) -> Seal:
    """Seal `leaves`; a late seal (seal_no > 0) also lists exactly which events it covers."""
    ls = ordered(leaves)
    s = Seal(
        day=int(bucket[:8]),
        bucket=bucket,
        shard=shard,
        seal_no=seal_no,
        event_count=len(ls),
        first_event=ls[0].event_id if ls else None,
        last_event=ls[-1].event_id if ls else None,
        leaf_ids=tuple(leaf.event_id for leaf in ls) if seal_no > 0 else (),
        merkle_root=merkle_root([leaf.event_hash for leaf in ls]),
        prev_seal=prev_seal,
        sealed_at_ms=sealed_at_ms,
    )
    return _with_hash(s)


def _with_hash(s: Seal) -> Seal:
    from dataclasses import replace

    return replace(s, seal_hash=seal_hash(s))


def root_matches(seal: Seal, leaves: Sequence[Leaf]) -> bool:
    ls = ordered(leaves)
    return (
        len(ls) == seal.event_count
        and merkle_root([leaf.event_hash for leaf in ls]) == seal.merkle_root
        and (ls[0].event_id if ls else None) == seal.first_event
        and (ls[-1].event_id if ls else None) == seal.last_event
    )


@dataclass(frozen=True)
class SealCheck:
    name: str
    ok: bool
    shard: int
    seal_no: int | None = None
    detail: str | None = None


def verify_shard_hour(seals: Sequence[Seal], leaves: Sequence[Leaf], *, shard: int) -> list[SealCheck]:
    """Check one (bucket, shard): every seal's own hash, every Merkle root, and full coverage.

    The hour seal covers the shard-hour's events minus every late seal's `leaf_ids`; each late
    seal covers exactly its `leaf_ids`. An event no seal covers fails `all_events_sealed`.
    Chain links (prev_seal) span hours and are checked by `verify_links`.
    """
    out: list[SealCheck] = []
    by_no = {s.seal_no: s for s in seals}
    if 0 not in by_no:
        return [SealCheck("hour_seal_present", False, shard, 0, "no hour seal (seal_no 0)")]
    if len(by_no) != len(seals):
        out.append(SealCheck("seal_numbers_unique", False, shard, None, "duplicate seal_no"))
    expected_nos = list(range(len(by_no)))
    if sorted(by_no) != expected_nos:
        out.append(SealCheck("seal_numbers_contiguous", False, shard, None, f"seal_no {sorted(by_no)}"))
    for s in seals:
        if seal_hash(s) != s.seal_hash:
            out.append(SealCheck("seal_hash", False, shard, s.seal_no, "seal record altered"))
    by_id = {leaf.event_id: leaf for leaf in leaves}
    late_ids: set[uuid.UUID] = set()
    for no in sorted(by_no):
        if no == 0:
            continue
        s = by_no[no]
        missing = [i for i in s.leaf_ids if i not in by_id]
        if missing:
            out.append(
                SealCheck("late_leaves_present", False, shard, no, f"{len(missing)} sealed events missing")
            )
            continue
        if not root_matches(s, [by_id[i] for i in s.leaf_ids]):
            out.append(SealCheck("merkle_root", False, shard, no, "late seal root does not recompute"))
        late_ids.update(s.leaf_ids)
    hour = [leaf for leaf in leaves if leaf.event_id not in late_ids]
    s0 = by_no[0]
    if len(hour) > s0.event_count:
        out.append(
            SealCheck(
                "all_events_sealed", False, shard, 0, f"{len(hour) - s0.event_count} events not sealed yet"
            )
        )
    elif not root_matches(s0, hour):
        out.append(SealCheck("merkle_root", False, shard, 0, "hour seal root does not recompute"))
    if not out:
        out.append(SealCheck("shard_hour", True, shard))
    return out


def find_late(
    seal0: Seal,
    late: Sequence[Seal],
    leaves: Sequence[Leaf],
    *,
    since_us: int,
    max_combinations: int = MAX_LATE_COMBINATIONS,
):
    """Which events became visible after the hour seal was taken.

    The hour seal does not list its events (an hour can hold far too many ids for one row), so
    late events are found as the subset of recently written rows (WRITETIME >= since_us) whose
    removal makes the rest recompute to the hour seal's root and count. The rows written after
    the seal are tried first (the usual case, at any count); otherwise every subset of the right
    size is tried, while there are at most `max_combinations` of them. Returns that subset
    (possibly empty), or None when no subset works: the shard-hour no longer matches its seal.
    Each earlier late seal must still match its own rows before they are set aside, so a
    changed or deleted late-sealed row is a mismatch, never silently skipped.
    """
    from itertools import combinations
    from math import comb

    by_id = {leaf.event_id: leaf for leaf in leaves}
    for s in late:
        if any(i not in by_id for i in s.leaf_ids) or not root_matches(s, [by_id[i] for i in s.leaf_ids]):
            return None
    covered_late = {i for s in late for i in s.leaf_ids}
    rest = [leaf for leaf in leaves if leaf.event_id not in covered_late]
    extra = len(rest) - seal0.event_count
    if extra < 0:
        return None
    if extra == 0:
        return [] if root_matches(seal0, rest) else None

    def fits(ids: set) -> bool:
        return root_matches(seal0, [leaf for leaf in rest if leaf.event_id not in ids])

    candidates = [leaf for leaf in rest if leaf.write_us is not None and leaf.write_us >= since_us]
    sealed_us = seal0.sealed_at_ms * 1000
    after = [leaf for leaf in candidates if leaf.write_us is not None and leaf.write_us > sealed_us]
    if len(after) == extra and fits({leaf.event_id for leaf in after}):
        return after
    if len(candidates) < extra or comb(len(candidates), extra) > max_combinations:
        return None
    for combo in combinations(candidates, extra):
        if fits({leaf.event_id for leaf in combo}):
            return list(combo)
    return None


def verify_bucket_links(seals: Sequence[Seal], bucket: str) -> list[SealCheck]:
    """Chain links of one hour's seals, read against the seals around it.

    `seals` holds the hour's seals and the seals near it in time (the days before and after:
    a late seal of 23:00 is chained after the next day's first seals). No two seals of a shard
    may share a predecessor, and each of this hour's seals must name another seal of the set,
    unless it is its shard's earliest seal there (its predecessor lies outside the window).
    Seals of other hours are only context: their own links are checked when their hour is."""
    out: list[SealCheck] = []
    by_shard: dict[int, list[Seal]] = {}
    for s in seals:
        by_shard.setdefault(s.shard, []).append(s)
    for shard, ss in sorted(by_shard.items()):
        ordered_ss = sorted(ss, key=lambda x: (x.sealed_at_ms, x.bucket, x.seal_no))
        hashes = {s.seal_hash for s in ss}
        seen_prev: dict[bytes, Seal] = {}
        for i, s in enumerate(ordered_ss):
            if s.prev_seal in seen_prev:
                out.append(SealCheck("no_fork", False, shard, s.seal_no, f"{s.bucket} shares a predecessor"))
            seen_prev[s.prev_seal] = s
            if s.bucket == bucket and i > 0 and s.prev_seal not in hashes:
                out.append(SealCheck("prev_link", False, shard, s.seal_no, "does not link into the chain"))
    if not out:
        out.append(SealCheck("seal_chain", True, -1))
    return out


def verify_links(seals: Sequence[Seal]) -> list[SealCheck]:
    """Per shard, every prev_seal must name another seal in the set, and no two seals may share
    a predecessor (a fork). The earliest seal of each shard may point outside the set."""
    out: list[SealCheck] = []
    by_shard: dict[int, list[Seal]] = {}
    for s in seals:
        by_shard.setdefault(s.shard, []).append(s)
    for shard, ss in sorted(by_shard.items()):
        hashes = {s.seal_hash for s in ss}
        seen_prev: dict[bytes, Seal] = {}
        roots = 0
        for s in sorted(ss, key=lambda x: (x.sealed_at_ms, x.bucket, x.seal_no)):
            if s.prev_seal in seen_prev:
                out.append(SealCheck("no_fork", False, shard, s.seal_no, f"{s.bucket} shares a predecessor"))
            seen_prev[s.prev_seal] = s
            if s.prev_seal not in hashes:
                roots += 1
        if roots > 1:
            out.append(
                SealCheck("prev_link", False, shard, None, f"{roots} seals do not link into the chain")
            )
    if not out:
        out.append(SealCheck("seal_chain", True, -1))
    return out
