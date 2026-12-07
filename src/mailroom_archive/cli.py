"""`mailroom-archive` command line: schema, serve, verify, seal, export, analyze."""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Annotated

import structlog
import typer

from .blobs import FsBlobStore
from .settings import Settings

app = typer.Typer(no_args_is_help=True, add_completion=False)
schema_app = typer.Typer(no_args_is_help=True, help="Cassandra schema.")
verify_app = typer.Typer(no_args_is_help=True, help="Recompute hash chains.")
app.add_typer(schema_app, name="schema")
app.add_typer(verify_app, name="verify")
dojo_app = typer.Typer(
    no_args_is_help=True, help="Dojo runs (off unless MAILROOM_ARCHIVE_DOJO_RUNS_ENABLED)."
)
app.add_typer(dojo_app, name="dojo")


def _json_logs() -> None:
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper("iso"),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    )


def _profile(profile: str) -> str:
    if profile not in ("single", "small", "full"):
        raise typer.BadParameter("profile must be single, small or full")
    return profile


def _schema_session():
    from .store.session import connect

    s = Settings()
    return s, connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)


@schema_app.command("migrate")
def schema_migrate(
    profile: str = typer.Option("small", help="single | small | full (sets RF and compaction)"),
    keyspace: str | None = typer.Option(None, help="defaults to MAILROOM_ARCHIVE_KEYSPACE"),
    dry_run: bool = typer.Option(False, "--dry-run", help="list pending migrations; change nothing"),
) -> None:
    """Create the keyspace if needed and apply every pending migration, in order."""
    from .store.migrations import MigrationError, migrate
    from .store.schema import CassandraMigrationStore

    _profile(profile)
    s, session = _schema_session()
    ks = keyspace or s.keyspace
    try:
        result = migrate(CassandraMigrationStore(session, ks), ks, profile, dry_run=dry_run)  # type: ignore[arg-type]
    except MigrationError as e:
        typer.echo(f"{ks}: {e}", err=True)
        raise typer.Exit(1) from e
    finally:
        session.cluster.shutdown()
    verb = "would apply" if dry_run else "applied"
    names = ", ".join(m.label for m in result.applied) or "nothing"
    typer.echo(f"{ks}: {verb} {names} ({result.already} already applied)")


@schema_app.command("apply", hidden=True)
def schema_apply(
    profile: str = typer.Option("small", help="single | small | full"),
    keyspace: str | None = typer.Option(None, help="defaults to MAILROOM_ARCHIVE_KEYSPACE"),
) -> None:
    """Old name of `schema migrate`."""
    schema_migrate(profile=profile, keyspace=keyspace, dry_run=False)


@schema_app.command("status")
def schema_status(
    keyspace: str | None = typer.Option(None, help="defaults to MAILROOM_ARCHIVE_KEYSPACE"),
) -> None:
    """List each migration as applied or pending; exits 1 when any is pending or does not match."""
    from .store.migrations import MigrationError, load, plan
    from .store.schema import CassandraMigrationStore

    s, session = _schema_session()
    ks = keyspace or s.keyspace
    try:
        migrations = load()
        applied = CassandraMigrationStore(session, ks).applied()  # one read: the listing and exit agree
        p = plan(migrations, applied)
    except MigrationError as e:
        typer.echo(f"{ks}: {e}", err=True)
        raise typer.Exit(1) from e
    finally:
        session.cluster.shutdown()
    drifted = {m.version for m, _ in p.drifted}
    for m in migrations:
        a = applied.get(m.version)
        state = "changed" if m.version in drifted else "applied" if a else "pending"
        when = f" {a.applied_at:%Y-%m-%d %H:%M}Z" if a and a.applied_at else ""
        typer.echo(f"{m.label:<40} {state}{when}")
    for e in p.errors:
        typer.echo(e, err=True)
    raise typer.Exit(1 if p.pending or p.out_of_order or p.errors else 0)


@app.command()
def serve(host: str = "127.0.0.1", port: int = 8544) -> None:
    """Run the ingest and read API."""
    import uvicorn

    from .api.app import create_app

    _json_logs()
    uvicorn.run(create_app(Settings()), host=host, port=port, log_config=None)


@app.command()
def follow(
    sqlite: Annotated[Path, typer.Option(exists=True, file_okay=True, dir_okay=False, readable=True)],
    name: str = typer.Option(..., help="Stable, unique identity for this pipeline database."),
    archive_url: str = typer.Option("http://127.0.0.1:8544", help="Running archive ingest API."),
    once: bool = typer.Option(False, help="Run one bounded pass and exit; otherwise poll every second."),
    page_size: int = typer.Option(500, min=1, max=500, help="Source rows read per query (1 to 500)."),
    overlap_seconds: int = typer.Option(
        600, min=0, help="Seconds re-scanned behind timestamp checkpoints (addenda, documents)."
    ),
) -> None:
    """Follow a mailroom SQLite database read-only; checkpoint in Cassandra."""
    import sqlite3

    import httpx

    from .follower.runner import ArchiveClient, Follower
    from .follower.sqlite import SourceChanged, SQLiteSource
    from .store.cursors import CursorStore
    from .store.session import StoreUnavailable, connect

    if not name.strip():
        raise typer.BadParameter("name must not be blank")
    settings = Settings()
    if not settings.token:
        raise typer.BadParameter("set MAILROOM_ARCHIVE_TOKEN for ingest")
    _json_logs()

    async def run() -> None:
        session = connect(
            settings.cassandra_hosts,
            username=settings.cassandra_username,
            password=settings.cassandra_password,
        )
        try:
            async with httpx.AsyncClient(
                base_url=archive_url, headers={"Authorization": f"Bearer {settings.token}"}, timeout=10
            ) as client:
                follower = Follower(
                    SQLiteSource(sqlite),
                    ArchiveClient(client),
                    CursorStore(session, settings.keyspace),
                    name=name,
                    page_size=page_size,
                    overlap_seconds=overlap_seconds,
                )
                while True:
                    try:
                        result = await follower.poll_once()
                    except (httpx.HTTPError, StoreUnavailable, sqlite3.Error, SourceChanged) as exc:
                        if once:
                            raise
                        structlog.get_logger().warning(
                            "archive_follower_retry", error_type=type(exc).__name__
                        )
                    else:
                        structlog.get_logger().info(
                            "archive_follower_polled", rows=result.rows, events=result.events
                        )
                    if once:
                        return
                    await asyncio.sleep(1)
        finally:
            session.cluster.shutdown()

    asyncio.run(run())


@verify_app.command("doc")
def verify_doc(doc_id: str, as_json: bool = typer.Option(False, "--json")) -> None:
    """Verify one document's chain; exits 1 when any check fails."""
    from .store.session import connect
    from .store.timeline import TimelineStore
    from .verify import verify_events

    s = Settings()
    session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
    try:
        events = asyncio.run(TimelineStore(session, s.keyspace).timeline(doc_id))
    finally:
        session.cluster.shutdown()
    report = verify_events(doc_id, events, FsBlobStore(s.blob_dir))
    if as_json:
        typer.echo(report.model_dump_json())
    else:
        typer.echo(f"{doc_id}: {'ok' if report.ok else 'FAILED'} ({report.events} events)")
        for c in report.checks:
            if not c.ok:
                typer.echo(f"  {c.name} seq={c.seq} {c.detail or ''}")
    raise typer.Exit(0 if report.ok else 1)


# ---- analysis layer: seal, export, analyze (spec §6.4 seals, §7.5, §8) ------------------


def _bucket_arg(bucket: str) -> str:
    from .core.buckets import bucket_start_us

    try:
        if len(bucket) != 10 or not bucket.isdigit():
            raise ValueError(bucket)
        bucket_start_us(bucket)
    except ValueError as e:
        raise typer.BadParameter("bucket must be YYYYMMDDHH (UTC)") from e
    return bucket


def _since_us(since: str | None) -> int | None:
    from datetime import UTC, datetime

    if since is None:
        return None
    try:
        dt = datetime.fromisoformat(since)
    except ValueError as e:
        raise typer.BadParameter("since must be an ISO 8601 time, e.g. 2026-12-01T00:00:00Z") from e
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp()) * 1_000_000 + dt.microsecond


def _loop(make_pass, every: float | None) -> None:
    """Run one pass and exit 1 if it was not ok; or, with `every`, run one pass every `every`
    seconds until stopped. A loop does not exit on a failed pass or a store outage (the next
    pass may repair it): it logs `archive_pass_failed` at error level, for log-based alerting."""
    import time

    from .store.session import StoreUnavailable

    while True:
        try:
            rep = asyncio.run(make_pass())
        except StoreUnavailable as exc:
            if every is None:
                raise
            # a store outage: the next pass may find it back, as the follower's loop does
            structlog.get_logger().error("archive_pass_failed", error=type(exc).__name__)
            time.sleep(every)
            continue
        typer.echo(json.dumps(rep.to_dict() if hasattr(rep, "to_dict") else rep, default=str))
        if every is None:
            raise typer.Exit(0 if rep.ok else 1)
        if not rep.ok:
            structlog.get_logger().error("archive_pass_failed", report=type(rep).__name__)
        time.sleep(every)


@verify_app.command("seal")
def verify_seal(bucket: str, as_json: bool = typer.Option(False, "--json")) -> None:
    """Recompute one hour's Merkle seals from the live feed; exits 1 when any check fails."""
    from .store.feed import FeedStore
    from .store.session import connect
    from .verify import verify_bucket

    bucket = _bucket_arg(bucket)
    s = Settings()
    session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
    try:
        report = asyncio.run(verify_bucket(FeedStore(session, s.keyspace), bucket))
    finally:
        session.cluster.shutdown()
    if as_json:
        typer.echo(report.model_dump_json())
    else:
        typer.echo(
            f"{bucket}: {'ok' if report.ok else 'FAILED'} ({report.seals} seals, {report.events} events)"
        )
        for c in report.checks:
            if not c.ok:
                typer.echo(f"  {c.name} shard={c.shard} seal_no={c.seal_no} {c.detail or ''}")
    raise typer.Exit(0 if report.ok else 1)


@verify_app.command("warehouse")
def verify_warehouse_cmd(
    root: Annotated[
        Path | None, typer.Option(help="defaults to MAILROOM_ARCHIVE_WAREHOUSE_DIR/<keyspace>")
    ] = None,
    source: str = typer.Option(
        "all", help="parquet | iceberg | all (each output present, and that they agree)"
    ),
    snapshot: int | None = typer.Option(
        None, help="iceberg: verify this snapshot instead of the current one"
    ),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    """Verify the warehouse alone: file integrity, chains, event hashes and seals."""
    from .verify.warehouse import sources_agree, verify_warehouse

    wh_root = root or Settings().warehouse_root
    has = {
        "parquet": (wh_root / "_manifest.json").exists(),
        "iceberg": (wh_root / "iceberg" / "catalog.db").exists(),
    }
    if source == "all":
        if snapshot is not None:  # the agreement check reads both outputs as they are now
            raise typer.BadParameter("--snapshot goes with --source iceberg, not all")
        todo = [k for k, v in has.items() if v]
    elif source in has:
        todo = [source]
    else:
        raise typer.BadParameter("source must be parquet, iceberg or all")
    if not todo or not all(has[k] for k in todo):
        typer.echo(f"nothing exported under {wh_root} for {source}", err=True)
        raise typer.Exit(1)
    try:
        reports = [
            verify_warehouse(wh_root, k, snapshot_id=snapshot if k == "iceberg" else None) for k in todo
        ]
    except ValueError as e:  # an unknown snapshot, or the empty half of a compaction
        raise typer.BadParameter(str(e), param_hint="--snapshot") from e
    # compare the two outputs only when each verified on its own (a damaged file is already a failure)
    agree = sources_agree(wh_root) if len(todo) == 2 and all(r.ok for r in reports) else None
    ok = all(r.ok for r in reports) and (agree is None or agree.ok)
    if as_json:
        body = {"ok": ok, "reports": [r.model_dump() for r in reports]}
        if agree is not None:
            body["agreement"] = agree.model_dump()
        typer.echo(json.dumps(body))
    else:
        for report in reports:
            typer.echo(
                f"{report.source}{'@' + str(report.snapshot) if report.snapshot else ''}: "
                f"{'ok' if report.ok else 'FAILED'} ({report.events} events, {report.documents} documents, "
                f"{report.seals} seals over {report.sealed_hours} hours)"
            )
            for c in report.checks:
                if not c.ok:
                    typer.echo(f"  {c.name}: {c.count} e.g. {', '.join(c.examples[:5])}")
        if agree is not None:
            typer.echo(f"parquet and iceberg {'agree' if agree.ok else 'DIFFER'} ({agree.count} differences)")
    raise typer.Exit(0 if ok else 1)


@app.command()
def seal(
    every: float | None = typer.Option(None, help="seconds between passes; default: one pass and exit"),
    since: str | None = typer.Option(None, help="first run only: first hour to seal (ISO 8601, UTC)"),
) -> None:
    """Seal closed ingest hours with per-shard Merkle roots, and late events with late seals."""
    from .seal.sealer import Sealer
    from .store.feed import FeedStore
    from .store.session import connect

    s = Settings()
    since_us = _since_us(since)

    async def one():
        session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
        try:
            rep = await Sealer(FeedStore(session, s.keyspace)).run_pass(since_us=since_us)
        finally:
            session.cluster.shutdown()
        return _Out({**rep.__dict__, "ok": rep.ok}, rep.ok)

    _loop(one, every)


@app.command("export")
def export_cmd(
    every: float | None = typer.Option(None, help="seconds between passes (spec: 300); default: one pass"),
    since: str | None = typer.Option(None, help="first run only: export from this time (ISO 8601, UTC)"),
    output_format: str | None = typer.Option(
        None, "--format", help="parquet | iceberg | both; defaults to MAILROOM_ARCHIVE_EXPORT_FORMAT (both)"
    ),
    root: Annotated[
        Path | None, typer.Option(help="defaults to MAILROOM_ARCHIVE_WAREHOUSE_DIR/<keyspace>")
    ] = None,
) -> None:
    """Export the ingest feed to the Parquet warehouse: incremental, idempotent, reconciled."""
    from .analyze.views import write_views
    from .export.exporter import Exporter
    from .export.sinks import FORMATS, make_sinks
    from .store.feed import FeedStore
    from .store.session import connect
    from .store.timeline import TimelineStore

    s = Settings()
    since_us = _since_us(since)
    wh_root = root or s.warehouse_root
    fmt = output_format or s.export_format
    if fmt not in FORMATS:
        raise typer.BadParameter(f"format must be one of {', '.join(FORMATS)}")

    async def one():
        session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
        try:
            exporter = Exporter(
                FeedStore(session, s.keyspace),
                TimelineStore(session, s.keyspace),
                make_sinks(wh_root, fmt),
                blobs=FsBlobStore(s.blob_dir),
            )
            rep = await exporter.run_pass(since_us=since_us)
        finally:
            session.cluster.shutdown()
        write_views(wh_root, source="iceberg" if fmt == "iceberg" else "parquet")
        return rep

    _loop(one, every)


@app.command()
def analyze(
    query: str | None = typer.Option(None, "--query", "-q", help="a standard query: A1 to A8, or A1b"),
    sql: str | None = typer.Option(None, help="any SQL over the views"),
    fmt: str = typer.Option("table", "--format", help="table | csv | json"),
    list_queries: bool = typer.Option(False, "--list", help="list the standard queries"),
    source: str | None = typer.Option(
        None, help="parquet | iceberg; defaults to iceberg unless MAILROOM_ARCHIVE_EXPORT_FORMAT is parquet"
    ),
    snapshot: int | None = typer.Option(None, help="iceberg: read this snapshot id (time travel)"),
    as_of: str | None = typer.Option(None, help="iceberg: read the snapshot current at this time (ISO 8601)"),
    snapshots: bool = typer.Option(False, "--snapshots", help="iceberg: list the events table's snapshots"),
    root: Annotated[
        Path | None, typer.Option(help="defaults to MAILROOM_ARCHIVE_WAREHOUSE_DIR/<keyspace>")
    ] = None,
) -> None:
    """Query the warehouse with DuckDB. With no query, open the duckdb shell on the views."""
    import os
    import shutil

    import duckdb

    from .analyze.views import QUERIES, SOURCES, connect, write_views

    if list_queries:
        for name, (title, _) in QUERIES.items():
            typer.echo(f"{name}  {title}")
        raise typer.Exit(0)
    s = Settings()
    wh_root = root or s.warehouse_root
    src = source or ("parquet" if s.export_format == "parquet" else "iceberg")
    if src not in SOURCES:
        raise typer.BadParameter(f"source must be one of {', '.join(SOURCES)}")
    if snapshots:
        _list_snapshots(wh_root)
        raise typer.Exit(0)
    if query and sql:
        raise typer.BadParameter("give --query or --sql, not both")
    if fmt not in ("table", "csv", "json"):
        raise typer.BadParameter("format must be table, csv or json")
    names = {name.upper(): name for name in QUERIES}  # A1b is not all upper case
    if query:
        if query.upper() not in names:
            raise typer.BadParameter(f"unknown query {query}; try --list")
        query = names[query.upper()]
    if (snapshot is not None or as_of) and src != "iceberg":
        raise typer.BadParameter("--snapshot and --as-of need --source iceberg")
    if snapshot is not None and as_of:
        raise typer.BadParameter("give --snapshot or --as-of, not both")
    present = (
        (wh_root / "events").exists() if src == "parquet" else (wh_root / "iceberg" / "catalog.db").exists()
    )
    if not present:
        typer.echo(f"no {src} export under {wh_root} yet: run `mailroom-archive export` first", err=True)
        raise typer.Exit(1)
    pin = {}
    if snapshot is not None:
        pin["snapshot_id"] = snapshot
    if as_of:
        pin["as_of_ms"] = _since_us(as_of) // 1000
    try:
        views = write_views(wh_root, src, **pin)
        con = connect(wh_root, src, **pin)
    except ValueError as e:
        raise typer.BadParameter(str(e)) from e
    except FileNotFoundError as e:  # a catalog with no tables in it yet
        typer.echo(f"{e}: run `mailroom-archive export` first", err=True)
        raise typer.Exit(1) from None
    installed = {
        r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()
    }
    if "events" not in installed:  # views exist only for datasets with files
        con.close()
        typer.echo(
            f"no exported events in the {src} output under {wh_root}: run `mailroom-archive export` first",
            err=True,
        )
        raise typer.Exit(1)
    if not query and not sql:
        con.close()
        if exe := shutil.which("duckdb"):
            os.execv(exe, [exe, "-init", str(views)])
        typer.echo(f"views: {views}\nopen them with: duckdb -init {views}")
        raise typer.Exit(0)
    try:
        try:
            rel = con.sql(QUERIES[query][1] if query else sql)
        except duckdb.CatalogException as e:  # for example a seals view before any hour is sealed
            first = str(e).splitlines()[0]
            typer.echo(f"{first}; views here: {', '.join(sorted(installed))}", err=True)
            if "seal" in first:
                typer.echo(
                    "the seal views appear once `mailroom-archive seal` and `export` have run", err=True
                )
            raise typer.Exit(1) from None
        if fmt == "table":
            rel.show(max_rows=200, max_width=200)
        else:
            cols, rows = rel.columns, rel.fetchall()
            if fmt == "json":
                typer.echo(json.dumps([dict(zip(cols, r, strict=True)) for r in rows], default=str))
            else:
                import csv
                import sys

                w = csv.writer(sys.stdout)
                w.writerow(cols)
                w.writerows(rows)
    finally:
        con.close()


def _list_snapshots(root: Path) -> None:
    from datetime import UTC, datetime

    from .export.iceberg import WATERMARK_PROP, is_compaction_half, open_tables

    events, _ = open_tables(root, create=False)
    if events is None:
        typer.echo(f"no Iceberg tables under {root}", err=True)
        raise typer.Exit(1)
    for snap in events.snapshots():
        if is_compaction_half(snap):  # its append half follows, with the hour's rows
            continue
        props = snap.summary.additional_properties if snap.summary else {}
        when = datetime.fromtimestamp(snap.timestamp_ms / 1000, tz=UTC).isoformat()
        op = snap.summary.operation.value if snap.summary else ""
        added = props.get("added-records", "0")
        typer.echo(
            f"{snap.snapshot_id}  {when}  {op:9}  +{added} rows  watermark={props.get(WATERMARK_PROP, '-')}"
        )


class _Out:
    def __init__(self, d: dict, ok: bool):
        self.d, self.ok = d, ok

    def to_dict(self) -> dict:
        return self.d


def _dojo_off(s: Settings) -> bool:
    if not s.dojo_runs_enabled:
        typer.echo("dojo run follower is off (set MAILROOM_ARCHIVE_DOJO_RUNS_ENABLED=true to turn it on)")
        return True
    _need_record_package()
    if s.dojo_record_root is None:
        typer.echo("set MAILROOM_ARCHIVE_DOJO_RECORD_ROOT to the record store to follow", err=True)
        raise typer.Exit(2)
    return False


def _need_record_package() -> None:
    try:
        import mailroom_record  # noqa: F401
    except ImportError:
        typer.echo("the dojo commands need the record package: install mailroom-archive[dojo]", err=True)
        raise typer.Exit(2) from None


async def _dojo_pass(s: Settings, interval: float | None) -> int:
    """One pass, or follow until interrupted when ``interval`` is given. Returns the exit code."""
    import signal

    from .dojo.follower import DojoRunFollower
    from .dojo.store import DojoRunStore
    from .store.session import connect

    session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
    try:
        follower = DojoRunFollower(DojoRunStore(session, s.keyspace), s.dojo_record_root, enabled=True)
        if interval is not None:
            stop = asyncio.Event()
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(sig, stop.set)
            await follower.follow(interval, stop)
            return 0
        outcomes = await follower.sync_once()
    finally:
        session.cluster.shutdown()
    for o in outcomes:
        typer.echo(f"{o.run_id}: {o.status} ({o.detail or ''}; {o.events} events written)")
    return 1 if any(o.status in ("refused", "mismatch") for o in outcomes) else 0


@dojo_app.command("sync")
def dojo_sync() -> None:
    """One pass: verify and import every new sealed run. Exits 1 when a run is refused or mismatched."""
    s = Settings()
    if _dojo_off(s):
        raise typer.Exit(0)
    raise typer.Exit(asyncio.run(_dojo_pass(s, None)))


@dojo_app.command("follow")
def dojo_follow(interval: float | None = typer.Option(None, help="seconds between passes")) -> None:
    """Run passes until interrupted (default interval MAILROOM_ARCHIVE_DOJO_POLL_SECONDS)."""
    if interval is not None and not interval > 0:
        raise typer.BadParameter("must be a number of seconds above 0", param_hint="--interval")
    s = Settings()
    if _dojo_off(s):
        raise typer.Exit(0)
    _json_logs()
    raise typer.Exit(asyncio.run(_dojo_pass(s, interval if interval is not None else s.dojo_poll_seconds)))


@dojo_app.command("verify")
def dojo_verify(run_id: str, as_json: bool = typer.Option(False, "--json")) -> None:
    """Re-verify an imported run's chains from the archive alone; exits 1 when any fails."""
    import dataclasses

    _need_record_package()

    from .dojo.chain import check_imported
    from .dojo.store import DojoRunStore
    from .store.session import connect

    s = Settings()
    session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
    try:
        store = DojoRunStore(session, s.keyspace)

        found = asyncio.run(check_imported(store, run_id))
    finally:
        session.cluster.shutdown()
    if found is None:
        typer.echo(f"{run_id}: not imported", err=True)
        raise typer.Exit(2)
    row, report = found  # the row the check read: status and seal describe what was checked
    if as_json:
        import json

        typer.echo(json.dumps({"status": row.status, "seal_n": row.seal_n, **dataclasses.asdict(report)}))
    else:
        typer.echo(f"{run_id}: {'ok' if report.ok else 'FAILED'} ({report.events} events, seal {row.seal_n})")
        for p in report.problems:
            typer.echo(f"  {p.kind} doc={p.doc_id} seq={p.seq} {p.detail}")
    raise typer.Exit(0 if report.ok else 1)


@dojo_app.command("runs")
def dojo_runs(
    doc: str | None = typer.Option(None, "--doc", help="a document's content SHA-256 (64 hex)"),
    day: str | None = typer.Option(None, "--day", help="a UTC day, YYYY-MM-DD"),
    kind: str | None = typer.Option(None, "--kind", help="with --day: only runs of this kind"),
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    """List the indexed runs of a document (newest first) or of a day (by kind, newest first
    within each kind), with each run's current status.

    The follower records a run once its readback passes, just before it marks it imported, so
    the status is usually ``imported``; it shows ``importing`` or ``mismatch`` when that write
    was interrupted or a later seal failed its readback."""
    import dataclasses
    import json
    from datetime import date

    from .dojo.store import DojoRunStore, RunLookup, document_key, with_status
    from .store.session import connect

    if (doc is None) == (day is None):
        raise typer.BadParameter("give exactly one of --doc and --day", param_hint="--doc/--day")
    if kind is not None and day is None:
        raise typer.BadParameter("--kind goes with --day", param_hint="--kind")
    key = document_key(doc) if doc is not None else None
    if doc is not None and key is None:
        raise typer.BadParameter("must be 64 lowercase hex characters", param_hint="--doc")
    on: date | None = None
    if day is not None:
        try:
            on = date.fromisoformat(day)
        except ValueError:
            raise typer.BadParameter("must be a date, YYYY-MM-DD", param_hint="--day") from None

    async def listing(store: DojoRunStore) -> list[tuple[RunLookup, str | None]]:
        if key is not None:
            found = await store.runs_for_document(key)
        else:
            assert on is not None
            found = await store.runs_on_day(on, kind)
        return await with_status(store, found)

    s = Settings()
    session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
    try:
        rows = asyncio.run(listing(DojoRunStore(session, s.keyspace)))
    finally:
        session.cluster.shutdown()
    for r, status in rows:
        if as_json:
            typer.echo(json.dumps({**dataclasses.asdict(r), "status": status}))
        else:
            typer.echo(f"{r.created_at} {r.run_id} {r.kind} {status or '-'}")


@dojo_app.command("reindex")
def dojo_reindex() -> None:
    """Fill the by-document and by-day lookups for runs imported before migration 0004.

    Reads only the archive (dojo_runs and dojo_run_docs), so it needs neither the toggle nor
    the record store. Safe to repeat. Exits 1 when an imported row has no run header."""
    from .dojo.store import DojoRunStore, reindex
    from .store.session import connect

    s = Settings()
    session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
    try:
        runs, docs, skipped = asyncio.run(reindex(DojoRunStore(session, s.keyspace)))
    finally:
        session.cluster.shutdown()
    typer.echo(f"reindexed {runs} imported runs ({docs} document rows)")
    if skipped:
        typer.echo(f"skipped {skipped} imported rows with no run header", err=True)
        raise typer.Exit(1)
