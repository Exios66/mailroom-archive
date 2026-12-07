"""Event hashing (spec §6.1). The payload is hashed separately so it can spill to blobs."""

import hashlib
import json
from typing import Any, Final

from .canonical import canonical_bytes

HASH_VERSION: Final = "a1"


def sha256(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def event_hash(
    *,
    doc_id: str,
    seq: int,
    kind: str,
    occurred_us: int,
    actor: str,
    source: str,
    source_ref: str,
    payload_sha256: bytes,
    prev_hash: bytes,
) -> bytes:
    return sha256(
        canonical_bytes(
            {
                "hash_version": HASH_VERSION,
                "doc_id": doc_id,
                "seq": seq,
                "kind": kind,
                "occurred_us": occurred_us,
                "actor": actor,
                "source": source,
                "source_ref": source_ref,
                "payload_sha256": payload_sha256.hex(),
                "prev_hash": prev_hash.hex(),
            }
        )
    )


UPSTREAM_HASH_VERSION: Final = 2
UPSTREAM_FIELDS: Final = (
    "prev_hash",
    "doc_id",
    "entry_id",
    "matter_id",
    "actor",
    "timestamp",
    "event",
    "detail",
)


def upstream_entry_hash(row: dict[str, Any]) -> str:
    """The pipeline's audit-entry hash, version 2 (design §2, §6.1), as lowercase hex.

    SHA-256 of ``json.dumps(..., sort_keys=True)`` with the standard library's default
    separators and ASCII escaping, over ``hash_version`` and the row's own fields. This is
    the pipeline's format, not the archive's canonical JSON. ``detail`` must be the decoded
    object, as the follower stores it.
    """
    signed = {"hash_version": UPSTREAM_HASH_VERSION, **{k: row.get(k) for k in UPSTREAM_FIELDS}}
    return hashlib.sha256(json.dumps(signed, sort_keys=True).encode()).hexdigest()
