"""Where exported rows go. The exporter decides *what* to export; a sink decides how it is stored.

Two sinks, chosen by `MAILROOM_ARCHIVE_EXPORT_FORMAT` (`parquet`, `iceberg` or `both`):

- `ParquetSink`: plain Hive-partitioned Parquet files with a manifest (`warehouse.py`). Readable
  by anything that reads Parquet, with no catalog.
- `IcebergSink`: Apache Iceberg tables in a file-based catalog (`iceberg.py`). Atomic snapshots,
  schema evolution, time travel and partition pruning from table metadata.

Every sink answers the same questions, so dedupe, reconciliation and compaction run per sink:
a sink that missed rows (added later, or restored from backup) is filled from the timeline on
the next pass without rewriting the others.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Protocol

import duckdb
import pyarrow as pa

from ..core.buckets import bucket_end_us, date_of, hour_of
from ..seal.model import Seal
from .schema import SEALS
from .warehouse import Warehouse

COMPACT_MAX_BYTES = 512 * 1024 * 1024  # an hour bigger than this stays in parts (read in memory)


class Sink(Protocol):
    name: str

    def session(self) -> Iterator[dict[str, int]]: ...
    def exported_keys(self, doc_ids: list[str]) -> set[tuple[str, int]]: ...
    def write_events(self, by_bucket: dict[str, pa.Table], *, watermark_us: int) -> int: ...
    def hour_ids(self, bucket: str) -> dict[str, bool]: ...
    def compact(self, closed_before_us: int) -> tuple[int, int]: ...
    def seal_hashes(self, day: int) -> set[str]: ...
    def write_seals(self, day: int, seals: list[Seal]) -> bool: ...


def seal_rows(seals: list[Seal]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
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
            for s in sorted(seals, key=lambda s: (s.bucket, s.shard, s.seal_no))
        ],
        schema=SEALS,
    )


def dedupe_sorted(table: pa.Table) -> pa.Table:
    """One row per (doc_id, seq), preferring the row that came from the feed; sorted for pruning."""
    keep: dict[tuple[str, int], int] = {}
    docs, seqs, bf = (table.column(c).to_pylist() for c in ("doc_id", "seq", "feed_backfilled"))
    for i, key in enumerate(zip(docs, seqs, strict=True)):
        j = keep.get(key)
        if j is None or (bf[j] and not bf[i]):
            keep[key] = i
    return table.take(sorted(keep.values())).sort_by([("doc_id", "ascending"), ("seq", "ascending")])


class ParquetSink:
    name = "parquet"

    def __init__(self, warehouse: Warehouse):
        self.wh = warehouse

    @contextmanager
    def session(self) -> Iterator[dict[str, int]]:
        with self.wh.lock():
            recovered = self.wh.recover()
            self.wh.check_schema()
            yield recovered

    def _query(self, sql: str, files: list[str], *params) -> list[tuple]:
        if not files:
            return []
        con = duckdb.connect()
        try:
            return con.execute(sql, [files, *params]).fetchall()
        finally:
            con.close()

    def exported_keys(self, doc_ids: list[str]) -> set[tuple[str, int]]:
        rows = self._query(
            "SELECT doc_id, seq FROM read_parquet(?, hive_partitioning = false) "
            "WHERE doc_id IN (SELECT unnest(?::VARCHAR[]))",
            self.wh.paths(self.wh.files("events")),
            doc_ids,
        )
        return {(d, int(s)) for d, s in rows}

    def write_events(self, by_bucket: dict[str, pa.Table], *, watermark_us: int) -> int:
        for b, table in sorted(by_bucket.items()):
            self.wh.write_part("events", {"date": date_of(b), "hour": f"{hour_of(b):02d}"}, table)
        return len(by_bucket)

    def hour_ids(self, bucket: str) -> dict[str, bool]:
        prefix = f"events/date={date_of(bucket)}/hour={hour_of(bucket):02d}"
        files = self.wh.paths(self.wh.files("events", prefix))
        return dict(
            self._query(
                "SELECT event_id, feed_backfilled FROM read_parquet(?, hive_partitioning = false)", files
            )
        )

    def compact(self, closed_before_us: int) -> tuple[int, int]:
        """Merge each closed hour's parts into one file. Returns (compacted, skipped as too big)."""
        by_dir: dict[str, list[str]] = {}
        for rel in self.wh.files("events"):
            by_dir.setdefault(rel.rsplit("/", 1)[0], []).append(rel)
        done = skipped = 0
        for d, rels in sorted(by_dir.items()):
            if len(rels) < 2:
                continue
            _, date_part, hour_part = d.split("/")
            date, hour = date_part.removeprefix("date="), hour_part.removeprefix("hour=")
            if bucket_end_us(date.replace("-", "") + hour) > closed_before_us:
                continue  # still being written, re-scanned or reconciled
            if sum(self.wh.manifest["files"][r]["bytes"] for r in rels) > COMPACT_MAX_BYTES:
                skipped += 1
                continue
            self.wh.replace("events", rels, {"date": date, "hour": hour}, dedupe_sorted(self.wh.read(rels)))
            done += 1
        return done, skipped

    @staticmethod
    def _seal_date(day: int) -> str:
        d = str(day)
        return f"{d[:4]}-{d[4:6]}-{d[6:8]}"

    def seal_hashes(self, day: int) -> set[str]:
        old = self.wh.files("seals", f"seals/date={self._seal_date(day)}")
        return set(self.wh.read(old).column("seal_hash").to_pylist()) if old else set()

    def write_seals(self, day: int, seals: list[Seal]) -> bool:
        """Add the day's new seals. The day is rewritten as one file holding the seals it had
        and the new ones: a seal once exported is never dropped or changed."""
        date = self._seal_date(day)
        old = self.wh.files("seals", f"seals/date={date}")
        kept = self.wh.read(old).cast(SEALS) if old else seal_rows([])
        have = set(kept.column("seal_hash").to_pylist())
        new = [s for s in seals if s.seal_hash.hex() not in have]
        if not new:
            return False
        merged = pa.concat_tables([kept, seal_rows(new)]).sort_by(
            [("bucket", "ascending"), ("shard", "ascending"), ("seal_no", "ascending")]
        )
        self.wh.replace("seals", old, {"date": date}, merged)
        return True


FORMATS = ("parquet", "iceberg", "both")


def make_sinks(root, fmt: str) -> list:
    """The sinks for MAILROOM_ARCHIVE_EXPORT_FORMAT: parquet, iceberg or both (the default)."""
    from pathlib import Path

    from .iceberg import IcebergSink

    if fmt not in FORMATS:
        raise ValueError(f"export format must be one of {', '.join(FORMATS)}, not {fmt!r}")
    sinks: list = []
    if fmt in ("parquet", "both"):
        sinks.append(ParquetSink(Warehouse(Path(root))))
    if fmt in ("iceberg", "both"):
        sinks.append(IcebergSink(Path(root)))
    return sinks
