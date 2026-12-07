"""Versioned schema migrations for the archive keyspace.

Layout (see ``schema/README.md``):

- ``schema/keyspace.cql`` and ``schema/schema_version.cql`` are the bootstrap: they create the
  keyspace and the bookkeeping tables, are always re-runnable, and are not versioned.
- ``schema/migrations/NNNN_name.cql`` (one file) or ``schema/migrations/NNNN_name/*.cql`` (a
  folder, applied in file-name order) is migration ``NNNN``. Versions start at 1 and have no gaps.

Cassandra DDL is not transactional, so a migration that fails halfway is simply run again:
every DDL statement must be re-runnable (``IF NOT EXISTS`` / ``IF EXISTS``), which ``lint``
enforces. A migration is recorded in ``schema_version`` (with a checksum of its source) only
after all its statements ran and the cluster agreed on the schema. One runner at a time holds a
lightweight-transaction lock with a TTL.

Placeholders in every file: ``{ks}``, ``{rf}``, ``{timeline_compaction}``.
"""

from __future__ import annotations

import hashlib
import os
import re
import socket
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, Protocol

import structlog

_REPO_SCHEMA = Path(__file__).resolve().parents[3] / "schema"  # source checkout, editable install
_PACKAGED_SCHEMA = Path(__file__).resolve().parents[1] / "schema"  # wheel (pyproject force-include)
TIMELINE_COMPACTION = "{'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'L4'}"
LOCK_TTL_S = 900

log = structlog.get_logger()

Profile = Literal["single", "small", "full"]

_KS = re.compile(r"^[a-z][a-z0-9_]{0,47}$")
_NAME = re.compile(r"^(\d{4})_([a-z0-9][a-z0-9_]*?)(\.cql)?$")
_STRING = re.compile(r"'(?:[^']|'')*'")


class MigrationError(Exception):
    """The migrations on disk, or their state in the keyspace, are not safe to apply."""


def default_schema_dir() -> Path:
    """The schema shipped with this code: the wheel's copy when installed, else the checkout's."""
    return _PACKAGED_SCHEMA if _PACKAGED_SCHEMA.is_dir() else _REPO_SCHEMA


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    files: tuple[Path, ...]

    @property
    def label(self) -> str:
        return f"{self.version:04d}_{self.name}"

    @property
    def checksum(self) -> str:
        """sha256 over the raw source (file names and bytes), independent of keyspace and profile."""
        h = hashlib.sha256()
        for f in self.files:
            h.update(f.name.encode() + b"\0" + f.read_bytes() + b"\0")
        return h.hexdigest()


@dataclass(frozen=True)
class Applied:
    version: int
    name: str
    checksum: str
    applied_at: datetime | None = None
    applied_by: str | None = None


@dataclass
class Plan:
    """What `migrate` would do, and what stops it."""

    pending: list[Migration] = field(default_factory=list)
    drifted: list[tuple[Migration, Applied]] = field(default_factory=list)  # edited after applying
    unknown: list[Applied] = field(default_factory=list)  # applied, but not in this code
    out_of_order: list[Migration] = field(default_factory=list)  # pending below the newest applied

    def drift_errors(self) -> list[str]:
        out = [
            f"{m.label}: source changed after it was applied (checksum {a.checksum[:12]} in the "
            f"keyspace, {m.checksum[:12]} on disk); add a new migration instead of editing one"
            for m, a in self.drifted
        ]
        return out + [
            f"{m.label}: pending, but a later version is already applied; renumber it after the newest"
            for m in self.out_of_order
        ]

    def unknown_errors(self) -> list[str]:
        return [
            f"{a.version:04d}_{a.name}: applied to the keyspace but not in this code; "
            "the keyspace is newer than this checkout"
            for a in self.unknown
        ]

    @property
    def errors(self) -> list[str]:
        """Everything that stops `migrate`."""
        return self.drift_errors() + self.unknown_errors()


class MigrationStore(Protocol):
    """Where migrations are applied and recorded. Cassandra in production, a fake in unit tests."""

    def bootstrap(self, statements: list[str]) -> None: ...
    def applied(self) -> dict[int, Applied]:
        """Recorded migrations; {} when the bookkeeping table does not exist yet."""
        ...

    def acquire_lock(self, owner: str, ttl_s: int) -> str | None: ...
    def renew_lock(self, owner: str, ttl_s: int) -> bool: ...
    def release_lock(self, owner: str) -> None: ...
    def execute(self, statement: str) -> None: ...
    def record(self, row: Applied) -> None: ...


# --- loading, rendering, linting ------------------------------------------------------------


def load(schema_dir: Path | None = None) -> list[Migration]:
    """Every migration under schema_dir/migrations, by version; refuses bad names, duplicates, gaps."""
    root = (schema_dir or default_schema_dir()) / "migrations"
    found: dict[int, Migration] = {}
    for entry in sorted(root.iterdir()):
        if entry.name.startswith(".") or entry.name == "README.md":
            continue
        m = _NAME.match(entry.name)
        is_file = entry.is_file() and entry.suffix == ".cql"
        if not m or (entry.is_file() and not is_file) or (entry.is_dir() and m.group(3)):
            raise MigrationError(f"{entry.name}: not a migration (want NNNN_name.cql or NNNN_name/)")
        files = tuple(sorted(entry.glob("*.cql"))) if entry.is_dir() else (entry,)
        if not files:
            raise MigrationError(f"{entry.name}: folder holds no .cql files")
        version = int(m.group(1))
        if version in found:
            raise MigrationError(f"{entry.name}: version {version} is also {found[version].label}")
        found[version] = Migration(version, m.group(2), files)
    versions = sorted(found)
    if versions != list(range(1, len(versions) + 1)):
        raise MigrationError(f"versions must run 1..N with no gaps, found {versions}")
    return [found[v] for v in versions]


def split_statements(text: str) -> list[str]:
    """Split CQL on `;` and drop `--`, `//` and `/* */` comments, leaving '...' and $$...$$ literals
    (where those characters are data) untouched."""
    out: list[str] = []
    buf: list[str] = []
    i, n = 0, len(text)
    while i < n:
        c, two = text[i], text[i : i + 2]
        if two in ("--", "//"):
            i = text.find("\n", i)
            i = n if i < 0 else i
        elif two == "/*":
            end = text.find("*/", i + 2)
            if end < 0:
                raise MigrationError("unterminated /* comment")
            i = end + 2
        elif c == ";":
            out.append("".join(buf))
            buf = []
            i += 1
        elif c == "'" or two == "$$":
            close = "'" if c == "'" else "$$"
            j = i + len(close)
            while True:
                j = text.find(close, j)
                if j < 0:
                    raise MigrationError(f"unterminated string starting {text[i : i + 30]!r}")
                if close == "'" and text[j + 1 : j + 2] == "'":  # '' is an escaped quote
                    j += 2
                    continue
                break
            buf.append(text[i : j + len(close)])
            i = j + len(close)
        else:
            buf.append(c)
            i += 1
    out.append("".join(buf))
    return [stmt.strip() for stmt in out if stmt.strip()]


def render_text(text: str, keyspace: str, profile: Profile) -> list[str]:
    """Fill placeholders, drop comments, split into statements."""
    if not _KS.match(keyspace):
        raise ValueError(f"bad keyspace name: {keyspace!r}")
    if profile not in ("single", "small", "full"):
        raise ValueError(f"bad profile: {profile!r}")
    values = {
        "{ks}": keyspace,
        "{rf}": "1" if profile == "single" else "3",
        "{timeline_compaction}": TIMELINE_COMPACTION,
    }
    for key, val in values.items():
        text = text.replace(key, val)
    return split_statements(text)


def render_files(files: Iterable[Path], keyspace: str, profile: Profile) -> list[str]:
    out: list[str] = []
    for f in files:
        out += render_text(f.read_text(), keyspace, profile)
    return out


def lint(statement: str) -> str | None:
    """Why a statement is not safe to run twice, or None. DML (backfills) is always allowed."""
    s = " ".join(_STRING.sub("''", statement).upper().split())
    if s.startswith("CREATE ") and "IF NOT EXISTS" not in s and not s.startswith("CREATE OR REPLACE "):
        return "CREATE needs IF NOT EXISTS"
    if s.startswith("DROP ") and not re.match(r"DROP \w+( \w+)? IF EXISTS ", s):
        return "DROP needs IF EXISTS"
    if s.startswith("ALTER "):
        for verb, guard in (("ADD", "IF NOT EXISTS"), ("DROP", "IF EXISTS"), ("RENAME", "IF EXISTS")):
            if re.search(rf"\b{verb}\b", s) and not re.search(rf"\b{verb} {guard}\b", s):
                return f"ALTER ... {verb} needs {verb} {guard}"
        if not re.search(r"\b(ADD|DROP|RENAME|WITH)\b", s):
            return "ALTER is re-runnable only as guarded ADD, DROP or RENAME, or as WITH options"
    return None


_OBJECT = r"(TABLE|TYPE|INDEX|MATERIALIZED VIEW|FUNCTION|AGGREGATE)"


def _dropped_and_created(statements: list[str]) -> set[tuple[str, str]]:
    """Objects one migration both drops and creates: a retry after a later failure would drop the
    recreated object again, with whatever was written to it in between."""
    seen: dict[str, set[tuple[str, str]]] = {"DROP": set(), "CREATE": set()}
    for stmt in statements:
        s = " ".join(_STRING.sub("''", stmt).upper().split())
        m = re.match(rf"(DROP|CREATE(?: OR REPLACE)?) {_OBJECT} (?:IF (?:NOT )?EXISTS )?([\w.\"]+)", s)
        if m:
            seen[m.group(1).split()[0]].add((m.group(2).lower(), m.group(3).split(".")[-1].lower()))
    return seen["DROP"] & seen["CREATE"]


def check_lint(migrations: Iterable[Migration]) -> None:
    problems = []
    for m in migrations:
        statements = render_files(m.files, "lint_ks", "single")
        problems += [
            f"{m.label}: {why}: {stmt.splitlines()[0][:80]}" for stmt in statements if (why := lint(stmt))
        ]
        problems += [
            f"{m.label}: drops and recreates {kind} {name}; drop and create in separate migrations"
            for kind, name in sorted(_dropped_and_created(statements))
        ]
    if problems:
        raise MigrationError("migrations are not re-runnable:\n  " + "\n  ".join(problems))


# --- planning and running ----------------------------------------------------------------------


def plan(migrations: list[Migration], applied: dict[int, Applied]) -> Plan:
    p = Plan()
    known = {m.version: m for m in migrations}
    newest = max(applied, default=0)
    for m in migrations:
        a = applied.get(m.version)
        if a is None:
            (p.out_of_order if m.version < newest else p.pending).append(m)
        elif a.checksum != m.checksum:
            p.drifted.append((m, a))
    p.unknown = [a for v, a in sorted(applied.items()) if v not in known]
    return p


def bootstrap_statements(keyspace: str, profile: Profile, schema_dir: Path | None = None) -> list[str]:
    d = schema_dir or default_schema_dir()
    return render_files([d / "keyspace.cql", d / "schema_version.cql"], keyspace, profile)


def runner_id() -> str:
    return f"{socket.gethostname()}:{os.getpid()}"


@dataclass
class Result:
    applied: list[Migration]
    already: int  # migrations that were applied before this run


def migrate(
    store: MigrationStore,
    keyspace: str,
    profile: Profile,
    *,
    schema_dir: Path | None = None,
    dry_run: bool = False,
    owner: str | None = None,
) -> Result:
    """Bring the keyspace to the newest migration. Raises MigrationError and applies nothing when
    any migration drifted, is unknown or out of order, or another runner holds the lock."""
    schema_dir = schema_dir or default_schema_dir()
    migrations = load(schema_dir)
    check_lint(migrations)
    boot = bootstrap_statements(keyspace, profile, schema_dir)
    if dry_run:
        p = plan(migrations, store.applied())  # {} before the first run: everything pending
        if p.errors:
            raise MigrationError("\n".join(p.errors))
        return Result(applied=p.pending, already=len(migrations) - len(p.pending))

    store.bootstrap(boot)
    owner = owner or runner_id()
    try:  # inside the try: an acquire that times out may still have written our row
        holder = store.acquire_lock(owner, LOCK_TTL_S)
        if holder is not None:
            raise MigrationError(f"another migration holds the lock ({holder}); retry once it finishes")
        p = plan(migrations, store.applied())  # read under the lock
        if p.errors:
            raise MigrationError("\n".join(p.errors))
        done: list[Migration] = []
        for m in p.pending:
            for stmt in render_files(m.files, keyspace, profile):
                # renewed before every statement: one DDL can take minutes to reach agreement
                if not store.renew_lock(owner, LOCK_TTL_S):
                    raise MigrationError(f"lost the migration lock during {m.label}; nothing recorded for it")
                store.execute(stmt)
            store.record(
                Applied(m.version, m.name, m.checksum, datetime.now(UTC).replace(microsecond=0), owner)
            )
            done.append(m)
        return Result(applied=done, already=len(migrations) - len(p.pending))
    finally:
        try:
            store.release_lock(owner)
        except Exception as e:  # keep the original error; the lock expires after its TTL
            log.warning("schema_lock_release_failed", error=str(e), ttl_s=LOCK_TTL_S)


def status(store: MigrationStore, schema_dir: Path | None = None) -> tuple[list[Migration], Plan]:
    migrations = load(schema_dir)
    return migrations, plan(migrations, store.applied())


def require_current(store: MigrationStore, schema_dir: Path | None = None) -> None:
    """Refuse to serve against a keyspace that lacks, or changed, a migration this code relies on.
    A keyspace with migrations newer than this code is accepted: migrations only add, so the old
    code keeps working during a rolling upgrade."""
    _, p = status(store, schema_dir)
    errors = p.drift_errors() + [f"{m.label}: not applied" for m in p.pending]
    if errors:
        raise MigrationError(
            "keyspace schema is behind this code; run `mailroom-archive schema migrate`:\n  "
            + "\n  ".join(errors)
        )
