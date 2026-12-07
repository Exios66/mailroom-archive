"""Apache Iceberg output: the same rows as the Parquet sink, as Iceberg tables.

The catalog is a SQLite file (`<root>/iceberg/catalog.db`, pyiceberg's SqlCatalog) and the
table data lives under `<root>/iceberg/`, so nothing needs a catalog server. Tables:

- `archive.events`: partitioned by `hour(ingested_at)` (the ingest hour, the hour that seals
  it), sorted by `(doc_id, seq)`, zstd Parquet data files;
- `archive.seals`: unpartitioned (a few hundred small rows a day).

Every export chunk is one append, so one Iceberg snapshot: readers see all of a chunk's rows
or none. Each snapshot records the export watermark it brought the table to
(`mailroom.export.watermark_us`), which makes `analyze --snapshot` a precise "as exported at".
Compaction is one copy-on-write `overwrite` of a closed hour, so the table never needs delete
files and every snapshot's data is plain Parquet that any reader can scan. pyiceberg commits an
overwrite as two snapshots, a delete and then an append, so the delete one is a state the table
never meant to show (the hour empty): `resolve_snapshot` never selects it, and the snapshot
list hides it.

The schema version is a table property (`mailroom.schema_version`); a table written with
another version is refused, as for the Parquet manifest.
"""

from __future__ import annotations

import fcntl
import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa

from ..core.buckets import bucket_end_us, bucket_start_us
from ..seal.model import Seal
from .schema import EVENTS, EVENTS_VERSION, SEALS, SEALS_VERSION, SchemaDrift
from .sinks import COMPACT_MAX_BYTES, dedupe_sorted, seal_rows
from .warehouse import WarehouseLocked

NAMESPACE = "archive"
VERSION_PROP = "mailroom.schema_version"
WATERMARK_PROP = "mailroom.export.watermark_us"
TABLE_PROPS = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    "write.parquet.compression-level": "3",
    "write.target-file-size-bytes": str(128 * 1024 * 1024),
}


def _iso(us: int) -> str:
    return datetime.fromtimestamp(us / 1_000_000, tz=UTC).isoformat()


def catalog(root: Path):
    from pyiceberg.catalog.sql import SqlCatalog
    from sqlalchemy.engine import URL

    d = (Path(root) / "iceberg").resolve()
    if "?" in str(d) or "#" in str(d):
        raise ValueError(f"warehouse path may not contain '?' or '#': {d}")
    d.mkdir(parents=True, exist_ok=True)
    # URL.create escapes the path, so a root with a space or a percent sign opens the right file
    uri = URL.create("sqlite", database=str(d / "catalog.db")).render_as_string(hide_password=False)
    # pyiceberg's file IO takes a file URI's path as is, without percent-decoding it, so the
    # warehouse is given unencoded (Path.as_uri() would put data files in an encoded sibling)
    return SqlCatalog(NAMESPACE, uri=uri, warehouse=f"file://{d}")


def open_tables(root: Path, *, create: bool):
    """(events, seals) tables, or (None, None) when absent and not asked to create them."""
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.transforms import HourTransform, IdentityTransform

    cat = catalog(root)
    try:
        # seals first: an exporter writes events, then the seals that go with them, so a reader
        # that loads seals before events never pairs an events snapshot with seals newer than it
        seals = cat.load_table(f"{NAMESPACE}.seals")
        return cat.load_table(f"{NAMESPACE}.events"), seals
    except NoSuchTableError:
        if not create:
            return None, None
    cat.create_namespace_if_not_exists(NAMESPACE)
    events = cat.create_table_if_not_exists(
        f"{NAMESPACE}.events", schema=EVENTS, properties={**TABLE_PROPS, VERSION_PROP: str(EVENTS_VERSION)}
    )
    if events.spec().is_unpartitioned():
        with events.update_spec() as u:
            u.add_field("ingested_at", HourTransform(), "ingest_hour")
        with events.update_sort_order() as u:
            u.asc("doc_id", IdentityTransform())
            u.asc("seq", IdentityTransform())
    seals = cat.create_table_if_not_exists(
        f"{NAMESPACE}.seals", schema=SEALS, properties={**TABLE_PROPS, VERSION_PROP: str(SEALS_VERSION)}
    )
    return cat.load_table(f"{NAMESPACE}.events"), seals


def local_path(uri: str) -> str:
    """A catalog data-file location as the local path pyiceberg wrote it to: the URI's path,
    taken as is (pyiceberg's file IO does not percent-decode it either)."""
    from urllib.parse import urlparse

    return urlparse(uri).path if uri.startswith("file:") else uri


COMPACTED_PROP = "mailroom.compacted"


def is_compaction_half(snap) -> bool:
    """The delete snapshot pyiceberg commits first in a compaction's overwrite: its hour is
    empty, a state no reader should see."""
    from pyiceberg.table.snapshots import Operation

    s = snap.summary
    return s is not None and s.operation == Operation.DELETE and COMPACTED_PROP in s.additional_properties


def resolve_snapshot(events, *, snapshot_id: int | None = None, as_of_ms: int | None = None):
    """The events snapshot to read: a given id, the one current at `as_of_ms`, or the current
    one; never the delete half of a compaction (time travel to it lands on its append half)."""
    if snapshot_id is not None and as_of_ms is not None:
        raise ValueError("give a snapshot id or a time, not both")
    if snapshot_id is not None:
        snap = events.snapshot_by_id(snapshot_id)
        if snap is None:
            raise ValueError(f"no events snapshot {snapshot_id}")
        if is_compaction_half(snap):
            child = _child(events, snap)
            raise ValueError(
                f"snapshot {snapshot_id} is the first half of a compaction; read {child.snapshot_id}"
                if child
                else f"snapshot {snapshot_id} is the first half of an unfinished compaction"
            )
        return snap
    if as_of_ms is not None:
        snap = events.snapshot_as_of_timestamp(as_of_ms)
        if snap is None:
            raise ValueError("no events snapshot that early")
    else:
        snap = events.current_snapshot()
    while snap is not None and is_compaction_half(snap):
        snap = _child(events, snap)  # committed with it, so it exists
    return snap


def _child(events, snap):
    return next((s for s in events.snapshots() if s.parent_snapshot_id == snap.snapshot_id), None)


def paired_seals_snapshot(events, seals, snap):
    """The seals snapshot that goes with an events snapshot: the one current until the events
    table next moved on (a pass writes events, then seals), or the current one for the latest."""
    if snap is None:
        return None
    later = [s.timestamp_ms for s in events.snapshots() if s.timestamp_ms > snap.timestamp_ms]
    if not later:
        return seals.current_snapshot()
    return seals.snapshot_as_of_timestamp(min(later) - 1)


def _hour_filter(bucket: str):
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

    return And(
        GreaterThanOrEqual("ingested_at", _iso(bucket_start_us(bucket))),
        LessThan("ingested_at", _iso(bucket_end_us(bucket))),
    )


class IcebergSink:
    name = "iceberg"

    def __init__(self, root: Path):
        self.root = Path(root)
        self.events = self.seals = None

    @contextmanager
    def session(self) -> Iterator[dict[str, int]]:
        d = self.root / "iceberg"
        d.mkdir(parents=True, exist_ok=True)
        fd = os.open(d / ".lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as e:
                raise WarehouseLocked(str(d)) from e
            self.events, self.seals = open_tables(self.root, create=True)
            for t, want in ((self.events, EVENTS_VERSION), (self.seals, SEALS_VERSION)):
                have = t.properties.get(VERSION_PROP)
                if have != str(want):
                    raise SchemaDrift(
                        f"iceberg {t.name()} is schema v{have}, this code writes v{want}: migrate it first"
                    )
            yield {}
        finally:
            os.close(fd)

    def exported_keys(self, doc_ids: list[str]) -> set[tuple[str, int]]:
        from pyiceberg.expressions import In

        if not doc_ids or self.events.current_snapshot() is None:
            return set()
        t = self.events.scan(row_filter=In("doc_id", doc_ids), selected_fields=("doc_id", "seq")).to_arrow()
        return set(zip(t.column("doc_id").to_pylist(), t.column("seq").to_pylist(), strict=True))

    def write_events(self, by_bucket: dict[str, pa.Table], *, watermark_us: int) -> int:
        if not by_bucket:
            return 0
        table = pa.concat_tables([by_bucket[b] for b in sorted(by_bucket)])
        self.events.append(table, snapshot_properties={WATERMARK_PROP: str(watermark_us)})
        return 1

    def hour_ids(self, bucket: str) -> dict[str, bool]:
        if self.events.current_snapshot() is None:
            return {}
        t = self.events.scan(
            row_filter=_hour_filter(bucket), selected_fields=("event_id", "feed_backfilled")
        ).to_arrow()
        return dict(
            zip(t.column("event_id").to_pylist(), t.column("feed_backfilled").to_pylist(), strict=True)
        )

    def compact(self, closed_before_us: int) -> tuple[int, int]:
        """Rewrite each closed hour that holds several data files as one sorted file."""
        if self.events.current_snapshot() is None:
            return 0, 0
        by_hour: dict[int, list] = {}
        for task in self.events.scan().plan_files():
            by_hour.setdefault(task.file.partition[0], []).append(task.file)
        done = skipped = 0
        for hours_since_epoch, files in sorted(by_hour.items()):
            start = hours_since_epoch * 3_600_000_000
            if len(files) < 2 or start + 3_600_000_000 > closed_before_us:
                continue
            if sum(f.file_size_in_bytes for f in files) > COMPACT_MAX_BYTES:
                skipped += 1
                continue
            bucket = datetime.fromtimestamp(start / 1_000_000, tz=UTC).strftime("%Y%m%d%H")
            rows = self.events.scan(row_filter=_hour_filter(bucket)).to_arrow()
            merged = dedupe_sorted(rows.cast(EVENTS))
            self.events.overwrite(
                merged,
                overwrite_filter=_hour_filter(bucket),
                snapshot_properties={COMPACTED_PROP: bucket},
            )
            done += 1
        return done, skipped

    def seal_hashes(self, day: int) -> set[str]:
        from pyiceberg.expressions import StartsWith

        if self.seals.current_snapshot() is None:
            return set()
        t = self.seals.scan(
            row_filter=StartsWith("bucket", str(day)), selected_fields=("seal_hash",)
        ).to_arrow()
        return set(t.column("seal_hash").to_pylist())

    def write_seals(self, day: int, seals: list[Seal]) -> bool:
        have = self.seal_hashes(day)
        new = [s for s in seals if s.seal_hash.hex() not in have]  # seals are never rewritten
        if not new:
            return False
        self.seals.append(seal_rows(new))
        return True
