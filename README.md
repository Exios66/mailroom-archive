# mailroom-archive

A content-hash archive and ingest service for the mailroom document pipeline. It records every
document's arrival, status history, traces and audit records in a replicated Cassandra store,
keeps them hash-chained and verifiable. The read-only SQLite follower retains original audit
rows, later judge outcomes/rescores, attempts and observed catalog revisions. Parquet/DuckDB
analytics and a load simulator are subsequent planned milestones.

Design: [docs/superpowers/specs/2026-11-20-mailroom-archive-design.md](docs/superpowers/specs/2026-11-20-mailroom-archive-design.md)

Current work: [SQL follower and outcome-retention plan](docs/superpowers/plans/2026-11-20-archive-following.md).

## Quick start

```bash
docker compose -p mailroom-archive -f ops/compose.yml --profile single up -d --wait
uv run mailroom-archive schema migrate --profile single
MAILROOM_ARCHIVE_TOKEN=change-me MAILROOM_ARCHIVE_READ_TOKEN=change-me-too uv run mailroom-archive serve
```

Then post events:

```bash
curl -s localhost:8544/v1/events -H 'authorization: Bearer change-me' -H 'content-type: application/json' \
  -d '[{"doc_id":"doc-1","kind":"stage_changed","actor":"pipeline","source":"demo","source_ref":"demo:1",
        "occurred_us":1763650000000000,"payload":{"to_stage":"classified","doc_type":"contract"}}]'
curl -s localhost:8544/v1/verify/doc/doc-1 -H 'authorization: Bearer change-me-too'
```

Profiles, settings, the trust-zone requirements and the test suites are in
[docs/running.md](docs/running.md). Schema changes are numbered migrations: [schema/README.md](schema/README.md).

Analysis: an hourly Merkle sealer, an incremental exporter to Parquet and Apache Iceberg, and
DuckDB views with standard queries. See
[the analysis layer](docs/superpowers/specs/2026-12-07-archive-analysis-layer.md).

The archive can also hold verified copies of Mailroom Dojo runs, behind a toggle that is off by
default ([Dojo runs](docs/running.md#dojo-runs)).
