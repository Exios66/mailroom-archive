"""The Parquet warehouse on disk: partitioned files, an atomic manifest, and crash recovery.

Layout (spec §8.1), one root per keyspace:

    <root>/events/date=YYYY-MM-DD/hour=HH/part-<uuid>.parquet
    <root>/seals/date=YYYY-MM-DD/part-<uuid>.parquet
    <root>/_manifest.json      every file: dataset, schema version, rows, bytes, sha256
    <root>/views.sql           the DuckDB views (written by `analyze`)

Every file is written to a dot-prefixed temporary name (which no `*.parquet` glob matches),
fsynced, renamed into place, and only then listed in the manifest, which is itself replaced
atomically. A replacement (compaction, a seals day) first saves its intent (new path, old
paths) in the manifest, so after a crash `recover()` either finishes it (the new file landed:
the old ones are deleted, and their directories synced before the intent is cleared) or
abandons it (the old ones stand): rows are never lost and never left counted twice.
`recover()` runs at the start of every pass. No crash can leave a listed file missing, so a
missing one was deleted by something else: it moves to the manifest's `lost` list, which
`verify warehouse` reports, rather than disappearing from the record.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from .schema import DATASETS, SchemaDrift, file_identity, same_columns

log = structlog.get_logger()

MANIFEST = "_manifest.json"
MANIFEST_FORMAT = 1
ROW_GROUP_ROWS = 500_000
ZSTD_LEVEL = 3


class WarehouseLocked(RuntimeError):
    """Another exporter holds this warehouse root."""


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _make_dirs(d: Path) -> None:
    """Create `d` and any missing parents, durably: each new directory's entry is synced in its
    parent, so a power cut cannot leave a listed part under a directory that is gone."""
    created = []
    p = d
    while not p.exists():
        created.append(p)
        p = p.parent
    d.mkdir(parents=True, exist_ok=True)
    for c in reversed(created):  # top down: a parent's entry is durable before its child's
        _fsync_dir(c.parent)


def _same_file(record: dict, path: Path) -> bool:
    return (
        path.stat().st_size == record["bytes"]
        and pq.read_metadata(path).num_rows == record["rows"]
        and file_sha256(path) == record["sha256"]
    )


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def partition_dir(dataset: str, partition: dict[str, str]) -> str:
    return "/".join([dataset, *(f"{k}={v}" for k, v in partition.items())])


class Warehouse:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.manifest = self._load()

    # ---- concurrency -------------------------------------------------------------------
    @contextmanager
    def lock(self) -> Iterator[None]:
        """One writer per root; a second exporter fails fast instead of interleaving files."""
        fd = os.open(self.root / ".lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as e:
                raise WarehouseLocked(str(self.root)) from e
            self.manifest = self._load()
            yield
        finally:
            os.close(fd)

    # ---- manifest ----------------------------------------------------------------------
    def _load(self) -> dict:
        path = self.root / MANIFEST
        if not path.exists():
            return {"format": MANIFEST_FORMAT, "datasets": {}, "files": {}}
        m = json.loads(path.read_text())
        if m.get("format") != MANIFEST_FORMAT:
            raise SchemaDrift(f"manifest format {m.get('format')} (this code writes {MANIFEST_FORMAT})")
        return m

    def _save(self) -> None:
        tmp = self.root / f".{MANIFEST}.{uuid.uuid4().hex}.tmp"
        tmp.write_text(json.dumps(self.manifest, indent=1, sort_keys=True))
        with open(tmp, "rb") as f:
            os.fsync(f.fileno())
        os.replace(tmp, self.root / MANIFEST)
        _fsync_dir(self.root)

    def check_schema(self) -> None:
        """Refuse to touch a dataset written with a different schema version than this code's."""
        for name, info in self.manifest["datasets"].items():
            if name in DATASETS and info["schema_version"] != DATASETS[name][1]:
                raise SchemaDrift(
                    f"{name} on disk is schema v{info['schema_version']}, this code writes "
                    f"v{DATASETS[name][1]}: migrate the dataset before exporting into it"
                )

    def files(self, dataset: str, prefix: str | None = None) -> list[str]:
        """Manifest paths of one dataset, optionally under one partition directory."""
        want = prefix.rstrip("/") + "/" if prefix else dataset + "/"
        return sorted(
            p for p, f in self.manifest["files"].items() if f["dataset"] == dataset and p.startswith(want)
        )

    def paths(self, rels: list[str]) -> list[str]:
        return [str(self.root / r) for r in rels]

    # ---- recovery ----------------------------------------------------------------------
    def recover(self) -> dict[str, int]:
        """Settle what a crash left: finish or abandon an interrupted replacement, adopt
        complete files that were renamed into place but not yet listed, and remove temporary
        files. A listed file that is gone moves to the `lost` list."""
        out = {
            "lost": 0,
            "adopted": 0,
            "restored": 0,
            "temp_removed": 0,
            "foreign": 0,
            "replaced": 0,
            "abandoned": 0,
        }
        for rel in list(self.manifest.get("replacing", {})):
            path = self.root / rel
            if path.exists():  # the new part landed: list it if need be, then retire the old ones
                if rel not in self.manifest["files"]:
                    self._list(rel, path, rel.split("/", 1)[0])
                self._finish_replace(rel)
                out["replaced"] += 1
            else:  # it never landed: the old parts stand (a temp file, if any, goes below)
                del self.manifest["replacing"][rel]
                out["abandoned"] += 1
        lost = [rel for rel in self.manifest["files"] if not (self.root / rel).exists()]
        for rel in lost:  # deleted outside this code: keep the record, for verify to report
            self.manifest.setdefault("lost", {})[rel] = self.manifest["files"].pop(rel)
            out["lost"] += 1
        if lost:
            log.error("archive_warehouse_files_lost", files=lost[:20], count=len(lost))
        # only this output's own folders: the Iceberg output keeps its own files under the root
        scanned = [
            *self.root.glob(".*.tmp"),
            *(p for ds in DATASETS if (self.root / ds).is_dir() for p in (self.root / ds).rglob("*")),
        ]
        for path in scanned:
            if not path.is_file():
                continue
            rel = path.relative_to(self.root).as_posix()
            if path.name.startswith(".") and path.name.endswith(".tmp"):
                path.unlink()
                out["temp_removed"] += 1
            elif path.suffix == ".parquet" and rel not in self.manifest["files"]:
                ds = rel.split("/", 1)[0]
                try:
                    schema = pq.read_schema(path)
                except Exception:  # unreadable: leave it for a person, report it
                    out["foreign"] += 1
                    continue
                ident = file_identity(schema)
                if not (
                    ds in DATASETS
                    and ident == (ds, DATASETS[ds][1])
                    and same_columns(schema, DATASETS[ds][0])
                ):
                    out["foreign"] += 1
                    continue
                was = self.manifest.get("lost", {}).get(rel)
                if was is None:
                    self._list(rel, path, ds)
                    out["adopted"] += 1
                elif _same_file(was, path):  # the lost file came back as it was
                    self._list(rel, path, ds)
                    del self.manifest["lost"][rel]
                    out["restored"] += 1
                else:  # another file at a lost path: keep the record, leave it for verify
                    log.error("archive_warehouse_lost_file_differs", file=rel)
                    out["foreign"] += 1
        if out["lost"] or out["adopted"] or out["restored"] or out["replaced"] or out["abandoned"]:
            self._save()
        if any(out.values()):
            log.warning("archive_warehouse_recovered", **out)
        return out

    def _list(self, rel: str, path: Path, dataset: str) -> None:
        meta = pq.read_metadata(path)
        self.manifest["files"][rel] = {
            "dataset": dataset,
            "schema_version": DATASETS[dataset][1],
            "rows": meta.num_rows,
            "bytes": path.stat().st_size,
            "sha256": file_sha256(path),
        }
        self.manifest["datasets"].setdefault(dataset, {"schema_version": DATASETS[dataset][1]})

    # ---- writing -----------------------------------------------------------------------
    def write_part(
        self, dataset: str, partition: dict[str, str], table: pa.Table, *, rel: str | None = None
    ) -> str:
        """Write one immutable part and list it. Returns its path relative to the root."""
        schema = DATASETS[dataset][0]
        if not same_columns(table.schema, schema):
            raise SchemaDrift(f"{dataset}: table does not match schema v{DATASETS[dataset][1]}")
        table = table.replace_schema_metadata(schema.metadata)
        d = self.root / partition_dir(dataset, partition)
        _make_dirs(d)
        name = rel.rsplit("/", 1)[1] if rel else f"part-{uuid.uuid4().hex}.parquet"
        tmp = d / f".{name}.tmp"
        pq.write_table(
            table,
            tmp,
            compression="zstd",
            compression_level=ZSTD_LEVEL,
            row_group_size=ROW_GROUP_ROWS,
            write_statistics=True,
        )
        with open(tmp, "rb") as f:
            os.fsync(f.fileno())
        os.replace(tmp, d / name)
        _fsync_dir(d)
        rel = f"{partition_dir(dataset, partition)}/{name}"
        self._list(rel, d / name, dataset)
        self._save()
        return rel

    def replace(self, dataset: str, old: list[str], partition: dict[str, str], table: pa.Table) -> str:
        """Swap `old` parts for one new part holding the same rows.

        The intent (new path, old paths) is saved in the manifest before the new file is
        written, so a crash at any point leaves either the old parts (the new file never landed:
        `recover` drops the intent) or the new one (it landed: `recover` deletes the old ones).
        Readers never see both for longer than the window between two file operations.
        """
        rel = f"{partition_dir(dataset, partition)}/part-{uuid.uuid4().hex}.parquet"
        self.manifest.setdefault("replacing", {})[rel] = list(old)
        self._save()
        self.write_part(dataset, partition, table, rel=rel)
        self._finish_replace(rel)
        self._save()
        return rel

    def _finish_replace(self, rel: str) -> None:
        """Delete the replaced parts and sync their directories. The caller then saves the
        manifest without the intent: were the unlinks not durable first, a power cut could bring
        an old part back after the intent is gone, and recovery would adopt it beside the new."""
        dirs = set()
        for o in self.manifest["replacing"][rel]:
            (self.root / o).unlink(missing_ok=True)
            dirs.add((self.root / o).parent)
        for d in sorted(dirs):
            if d.exists():
                _fsync_dir(d)
        for o in self.manifest["replacing"].pop(rel):
            self.manifest["files"].pop(o, None)

    def read(self, rels: list[str]) -> pa.Table | None:
        """Concatenate listed parts (file columns only; no hive partition columns)."""
        if not rels:
            return None
        return pa.concat_tables([pq.ParquetFile(self.root / r).read() for r in rels])
