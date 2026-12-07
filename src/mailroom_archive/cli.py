"""`mailroom-archive` command line: schema, serve, verify."""

from __future__ import annotations

import asyncio
import logging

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


@schema_app.command("apply")
def schema_apply(
    profile: str = typer.Option("small", help="single | small | full"),
    keyspace: str | None = typer.Option(None, help="defaults to MAILROOM_ARCHIVE_KEYSPACE"),
) -> None:
    """Create the keyspace and every table (idempotent)."""
    from .store.schema import apply_schema
    from .store.session import connect

    if profile not in ("single", "small", "full"):
        raise typer.BadParameter("profile must be single, small or full")
    s = Settings()
    session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
    try:
        tables = apply_schema(session, keyspace or s.keyspace, profile)  # type: ignore[arg-type]
    finally:
        session.cluster.shutdown()
    typer.echo(f"{keyspace or s.keyspace}: {len(tables)} tables")


@app.command()
def serve(host: str = "127.0.0.1", port: int = 8544) -> None:
    """Run the ingest and read API."""
    import uvicorn

    from .api.app import create_app

    _json_logs()
    uvicorn.run(create_app(Settings()), host=host, port=port, log_config=None)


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
    s = Settings()
    if _dojo_off(s):
        raise typer.Exit(0)
    _json_logs()
    raise typer.Exit(asyncio.run(_dojo_pass(s, interval or s.dojo_poll_seconds)))


@dojo_app.command("verify")
def dojo_verify(run_id: str, as_json: bool = typer.Option(False, "--json")) -> None:
    """Re-verify an imported run's chains from the archive alone; exits 1 when any fails."""
    import dataclasses

    _need_record_package()

    from .dojo.chain import check_run
    from .dojo.store import DojoRunStore
    from .store.session import connect

    s = Settings()
    session = connect(s.cassandra_hosts, username=s.cassandra_username, password=s.cassandra_password)
    try:
        store = DojoRunStore(session, s.keyspace)

        async def check():
            row = await store.get_run(run_id)
            if row is None or row.seal_n is None:
                return None
            heads = {d.doc_id: d.head_hash.hex() for d in await store.docs(run_id)}
            return row, await check_run(store, run_id, heads, row.seal_event_count or 0)

        found = asyncio.run(check())
    finally:
        session.cluster.shutdown()
    if found is None:
        typer.echo(f"{run_id}: not imported", err=True)
        raise typer.Exit(2)
    row, report = found
    if as_json:
        import json

        typer.echo(json.dumps({"status": row.status, "seal_n": row.seal_n, **dataclasses.asdict(report)}))
    else:
        typer.echo(f"{run_id}: {'ok' if report.ok else 'FAILED'} ({report.events} events, seal {row.seal_n})")
        for p in report.problems:
            typer.echo(f"  {p.kind} doc={p.doc_id} seq={p.seq} {p.detail}")
    raise typer.Exit(0 if report.ok else 1)
