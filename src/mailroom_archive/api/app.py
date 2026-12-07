"""FastAPI app. `create_app(settings)` wires Cassandra; tests pass `deps` with fakes instead."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import structlog
from fastapi import Depends, FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from ..blobs import FsBlobStore
from ..settings import Settings
from ..spool import Spool
from ..store.arrivals import ArrivalStore
from ..store.feed import FeedStore
from ..store.migrations import require_current
from ..store.schema import CassandraMigrationStore
from ..store.session import DRIVER_OUTAGES, StoreUnavailable, connect, quorum_probe
from ..store.timeline import TimelineStore
from ..writer.pool import EventRejected, IdempotencyConflict, ShardPool
from . import routes_events, routes_read
from .auth import require_read
from .metrics import Metrics

log = structlog.get_logger()


@dataclass
class Deps:
    store: Any
    pool: Any
    arrivals: Any | None
    blobs: Any
    session: Any | None = None
    ready: Callable[[], Awaitable[bool]] | None = None
    feed: Any | None = None  # events_by_time and seals, for seal verification


def cassandra_deps(settings: Settings) -> Deps:
    session = connect(
        settings.cassandra_hosts, username=settings.cassandra_username, password=settings.cassandra_password
    )
    try:  # refuse to serve against a keyspace that misses a migration this code relies on
        require_current(CassandraMigrationStore(session, settings.keyspace))
    except DRIVER_OUTAGES as e:  # no quorum yet: start anyway and spool, as for any outage
        log.warning("schema_check_skipped", error=str(e))
    except BaseException:
        session.cluster.shutdown()
        raise

    ready = quorum_probe(session, settings.keyspace)
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    blobs = FsBlobStore(settings.blob_dir)
    store = TimelineStore(session, settings.keyspace)
    pool = ShardPool(
        store,
        Spool(settings.spool_path),
        shards=settings.shards,
        queue_size=settings.queue_size,
        blobs=blobs,
        health=ready,
    )
    return Deps(
        store=store,
        pool=pool,
        arrivals=ArrivalStore(session, settings.keyspace, blobs),
        blobs=blobs,
        session=session,
        ready=ready,
        feed=FeedStore(session, settings.keyspace),
    )


def create_app(settings: Settings, *, deps: Deps | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if app.state.deps is None:
            app.state.deps = cassandra_deps(settings)
            app.state.metrics = Metrics(app.state.deps)
        await app.state.deps.pool.start()
        try:
            yield
        finally:
            await app.state.deps.pool.stop()
            if app.state.deps.session is not None:
                app.state.deps.session.cluster.shutdown()

    app = FastAPI(title="mailroom-archive", lifespan=lifespan)
    app.state.settings, app.state.deps = settings, deps
    app.state.metrics = Metrics(deps) if deps is not None else None
    app.include_router(routes_events.router)

    @app.exception_handler(IdempotencyConflict)
    async def idempotency_conflict(request: Request, exc: IdempotencyConflict) -> Response:
        return Response(json.dumps({"detail": str(exc)}), status_code=409, media_type="application/json")

    @app.exception_handler(EventRejected)
    async def event_rejected(request: Request, exc: EventRejected) -> Response:
        return Response(json.dumps({"detail": str(exc)}), status_code=422, media_type="application/json")

    @app.exception_handler(StoreUnavailable)
    async def store_unavailable(request: Request, exc: StoreUnavailable) -> Response:
        return Response(
            json.dumps({"detail": "store unavailable"}),
            status_code=503,
            headers={"Retry-After": "5"},
            media_type="application/json",
        )

    app.include_router(routes_read.router)

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"ok": True}

    @app.get("/readyz", dependencies=[Depends(require_read)])
    async def readyz(request: Request) -> Response:
        ready = request.app.state.deps.ready
        ok = True if ready is None else await ready()
        return Response(json.dumps({"ok": ok}), status_code=200 if ok else 503, media_type="application/json")

    @app.get("/metrics", dependencies=[Depends(require_read)])
    async def metrics(request: Request) -> Response:
        return Response(generate_latest(request.app.state.metrics.registry), media_type=CONTENT_TYPE_LATEST)

    return app
