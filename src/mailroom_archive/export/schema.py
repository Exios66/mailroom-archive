"""The warehouse's Parquet schemas: explicit, versioned, and stamped into every file.

A file carries `mailroom_archive.dataset` and `mailroom_archive.schema_version` in its
key-value metadata, and the manifest records the version per dataset. The exporter refuses
to add files of one version to a dataset written with another (`SchemaDrift`): mixing them
silently is how a column changes meaning under an analyst. A version bump comes with a
migration that rewrites the dataset, or a new dataset name.

Rules for evolving a schema (and so when to bump the version):

- adding a nullable column at the end: bump; readers using `union_by_name` keep working;
- renaming, retyping or removing a column, or changing what a column means: bump, and
  rewrite the dataset;
- never reuse a column name for a different meaning.
"""

from __future__ import annotations

import pyarrow as pa

META_DATASET = b"mailroom_archive.dataset"
META_VERSION = b"mailroom_archive.schema_version"

TS = pa.timestamp("us", tz="UTC")

# One row per event: the grain is (doc_id, seq). Hive partitions date=YYYY-MM-DD/hour=H are the
# *ingest* hour (from event_id), the same hour that seals it, and are not repeated as columns.
EVENTS_VERSION = 1
EVENTS = pa.schema(
    [
        pa.field("doc_id", pa.string(), nullable=False),
        pa.field("seq", pa.int32(), nullable=False),
        pa.field("event_id", pa.string(), nullable=False),  # timeuuid, canonical text
        pa.field("feed_shard", pa.int16(), nullable=False),  # xxhash64(doc_id) % 16, the seal's shard
        pa.field("kind", pa.string(), nullable=False),
        pa.field("actor", pa.string(), nullable=False),
        pa.field("source", pa.string(), nullable=False),
        pa.field("source_ref", pa.string(), nullable=False),
        pa.field("occurred_us", pa.int64(), nullable=False),  # the hashed value, exact
        pa.field("occurred_at", TS, nullable=False),  # when it happened
        pa.field("ingested_at", TS, nullable=False),  # when it was written (event_id)
        pa.field("payload", pa.string()),  # canonical JSON; null only if spilled and unreadable
        pa.field("payload_ref", pa.string()),
        pa.field("payload_sha256", pa.string(), nullable=False),  # lowercase hex
        pa.field("prev_hash", pa.string(), nullable=False),  # "" for seq 1
        pa.field("event_hash", pa.string(), nullable=False),
        pa.field("corrects_seq", pa.int32()),
        # current-state columns denormalized for analysis (see the design note for their timing)
        pa.field("matter_id", pa.string()),
        pa.field("doc_type", pa.string()),
        pa.field("stage", pa.string()),
        pa.field("channel", pa.string()),
        pa.field("sim_run_id", pa.string()),
        pa.field(
            "feed_backfilled", pa.bool_(), nullable=False
        ),  # true: written from doc_timeline, no feed row
    ],
    metadata={META_DATASET: b"events", META_VERSION: str(EVENTS_VERSION).encode()},
)

# One row per seal: grain (bucket, shard, seal_no). Partition date=YYYY-MM-DD of the sealed hour.
SEALS_VERSION = 1
SEALS = pa.schema(
    [
        pa.field("bucket", pa.string(), nullable=False),
        pa.field("shard", pa.int16(), nullable=False),
        pa.field("seal_no", pa.int32(), nullable=False),
        pa.field("event_count", pa.int32(), nullable=False),
        pa.field("first_event", pa.string()),
        pa.field("last_event", pa.string()),
        pa.field("leaf_ids", pa.list_(pa.string()), nullable=False),
        pa.field("merkle_root", pa.string(), nullable=False),
        pa.field("prev_seal", pa.string(), nullable=False),
        pa.field("seal_hash", pa.string(), nullable=False),
        pa.field("sealed_at_ms", pa.int64(), nullable=False),
    ],
    metadata={META_DATASET: b"seals", META_VERSION: str(SEALS_VERSION).encode()},
)

DATASETS: dict[str, tuple[pa.Schema, int]] = {
    "events": (EVENTS, EVENTS_VERSION),
    "seals": (SEALS, SEALS_VERSION),
}


class SchemaDrift(RuntimeError):
    """A dataset on disk was written with another schema version than this code writes."""


def file_identity(schema: pa.Schema) -> tuple[str | None, int | None]:
    md = schema.metadata or {}
    ds = md.get(META_DATASET)
    ver = md.get(META_VERSION)
    try:  # a foreign or damaged file: no identity, so it matches no dataset (never a crash)
        version = int(ver) if ver else None
    except ValueError:
        version = None
    return (ds.decode("utf-8", errors="replace") if ds else None, version)


def same_columns(a: pa.Schema, b: pa.Schema) -> bool:
    """Names, types and nullability, in order; metadata ignored."""
    return a.remove_metadata().equals(b.remove_metadata())
