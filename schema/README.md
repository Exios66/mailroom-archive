# Schema and migrations

The archive keyspace is built by numbered migrations, applied in order and recorded in the
keyspace itself, so every deployment can say which schema it has and move forward safely.

```bash
uv run mailroom-archive schema migrate --profile single --dry-run   # list what would run
uv run mailroom-archive schema migrate --profile single             # apply every pending migration
uv run mailroom-archive schema status                               # applied or pending; exit 1 if behind
```

`schema apply` is kept as an alias of `schema migrate`. `serve` refuses to start when the
keyspace lacks a migration this code ships, or when an applied one was edited.

## Layout

| Path | What it is |
|---|---|
| `keyspace.cql` | Bootstrap: creates the keyspace. `{rf}` comes from the profile, and only on creation. |
| `schema_version.cql` | Bootstrap: `schema_version` (one row per applied migration) and `schema_lock` (one runner at a time). |
| `migrations/NNNN_name.cql` | Migration `NNNN`: one file. |
| `migrations/NNNN_name/*.cql` | Migration `NNNN`: a folder, its files applied in name order (`0001_baseline` keeps one file per table). |

Placeholders in every file: `{ks}`, `{rf}`, `{timeline_compaction}`. Comments (`--`, `//`,
`/* */`) are dropped and statements split on `;`, except inside `'...'` and `$$...$$` literals.
Wheels carry this folder as `mailroom_archive/schema`, so an installed package migrates the same
schema it was built with.

## How a run works

1. Create the keyspace and the bookkeeping tables (both re-runnable).
2. Take the lock: a lightweight-transaction row in `schema_lock` with a 15-minute TTL, renewed before
   every statement. A second runner stops with the holder's `host:pid`.
3. Read `schema_version` and plan. The run stops before changing anything when an applied
   migration's source changed (checksum mismatch), when the keyspace has a version this code does
   not know (it is newer than the checkout), or when a pending version is lower than the newest
   applied one (two branches took the same number).
4. Apply each pending migration's statements, wait for every node to agree on the schema, then
   record the version with the sha256 of its source.

Cassandra DDL is not transactional: a migration that fails halfway is left unrecorded and runs again
from its first statement next time. That is why every DDL statement must be safe to run twice, and
the runner refuses any that is not: `CREATE ... IF NOT EXISTS`, `DROP ... IF EXISTS`,
`ALTER ... ADD IF NOT EXISTS`, `ALTER ... DROP IF EXISTS`, `ALTER ... RENAME IF EXISTS` (Cassandra 5.0
or later). Data statements (backfills) must be idempotent too; Cassandra writes are upserts. A migration may
not drop and recreate the same table, type or index: a retry would drop it again, with anything
written to it since; put the drop and the create in separate migrations.

## Adding a migration

1. Take the next free number at the moment your branch merges: `ls schema/migrations`, then
   `NNNN_what_it_does.cql` (or a folder for several tables). If another branch merged the same
   number first, renumber yours; the runner refuses duplicates, gaps and out-of-order versions.
2. Write re-runnable statements with the placeholders above. Prefer additive changes (new tables,
   new nullable columns): code from the previous release keeps working against them, so a rolling
   upgrade can migrate first and deploy second.
3. Never edit a migration once it is on `main`; fix it with a new one. Its checksum is recorded,
   and an edit stops every later run and `serve` until it is reverted.
4. Run `uv run pytest tests/unit/test_migrations.py` (the shipped set loads and passes the lint) and,
   with Cassandra up, `CASSANDRA_HOSTS=127.0.0.1 uv run pytest -m integration`.

### Example: `0002_doc_timeline_run_id.cql`

```sql
ALTER TABLE {ks}.doc_timeline ADD IF NOT EXISTS run_id text;
```

It adds a nullable, per-event column recording which pipeline run produced each timeline event.
Existing rows read it as null, so there is no backfill, and nothing writes it until the run-aware
ingest work does. Code that writes it must ship after the migration is applied everywhere.

## Keyspaces from before versioning

A keyspace built by the old `schema apply` has the baseline tables but no `schema_version`. The
first `schema migrate` adopts it: `0001_baseline` is the same `CREATE TABLE IF NOT EXISTS` files, so
it changes nothing and is recorded, and the later migrations apply as usual. `CREATE ... IF NOT
EXISTS` does not compare an existing table with the file, so adopt only keyspaces this project made.
