"""`mailroom-archive` command line: schema, serve, verify."""

from __future__ import annotations

import asyncio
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
