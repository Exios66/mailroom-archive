# Running mailroom-archive

## Cassandra profiles

`ops/compose.yml` runs Cassandra 5 under the compose project name `mailroom-archive`.

| Profile | Nodes | Heap / memory limit per node | Replication | Use |
|---|---|---|---|---|
| `single` | 1 | 512 MB / 1200 MB | RF 1 | development, CI |
| `small` | 3 | 512 MB / 1200 MB | RF 3 | an 8 GB machine; fault tests |
| `full` | 3 | 1 GB / 2 GB | RF 3 | a larger host |

```bash
ARCHIVE_ENV=small ARCHIVE_MEM=1200m docker compose -p mailroom-archive -f ops/compose.yml --profile small up -d --wait
uv run mailroom-archive schema migrate --profile small
```

The schema is a set of numbered migrations recorded in the keyspace (`schema status` lists
them; `serve` refuses a keyspace that lacks one). How they run and how to add one:
[schema/README.md](../schema/README.md).

Nodes join one at a time (Cassandra refuses concurrent bootstraps), so `small` and `full`
take a couple of minutes to become healthy. Stop and remove everything, data included, with
`docker compose -p mailroom-archive -f ops/compose.yml --profile full down -v`.

All reads and writes use `QUORUM`. With RF 3, any one node can be down with no effect. With
two down, writes go to the local spool and are replayed in order once a quorum is back.

## Settings

All settings come from environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `MAILROOM_ARCHIVE_CASSANDRA_HOSTS` | `127.0.0.1` | comma-separated contact points |
| `MAILROOM_ARCHIVE_CASSANDRA_USERNAME`, `..._PASSWORD` | unset | Cassandra authentication |
| `MAILROOM_ARCHIVE_KEYSPACE` | `archive` | `archive_sim` for simulator runs |
| `MAILROOM_ARCHIVE_TOKEN` | empty | write token (also reads) |
| `MAILROOM_ARCHIVE_READ_TOKEN` | empty | read-only token |
| `MAILROOM_ARCHIVE_DATA_DIR` | `./data` | spool (`spool.db`) and blobs (`blobs/`) |
| `MAILROOM_ARCHIVE_SHARDS` | `64` | writer shards |
| `MAILROOM_ARCHIVE_QUEUE_SIZE` | `2000` | events per shard queue before 429 |
| `MAILROOM_ARCHIVE_WAREHOUSE_DIR` | `./warehouse` | analysis warehouse; one folder per keyspace |
| `MAILROOM_ARCHIVE_EXPORT_FORMAT` | `both` | `parquet`, `iceberg` or `both` |
| `MAILROOM_ARCHIVE_DOJO_RUNS_ENABLED` | `false` | turns on the dojo run follower ([Dojo runs](#dojo-runs)) |
| `MAILROOM_ARCHIVE_DOJO_RECORD_ROOT` | unset | the `mailroom_record` store the follower reads (required when on) |
| `MAILROOM_ARCHIVE_DOJO_POLL_SECONDS` | `30` | seconds between `dojo follow` passes |

Every route except `/healthz` needs `Authorization: Bearer <token>`. With an empty token, no
request can authenticate, so set both before serving.

```bash
uv run mailroom-archive serve --host 127.0.0.1 --port 8544
uv run mailroom-archive verify doc <doc_id> --json
```

The spool must be on persistent storage under `MAILROOM_ARCHIVE_DATA_DIR`. If it isn't,
startup logs `archive_spool_ephemeral`.

## Read-only SQLite follower

Run the ingest API first, then run one follower for each pipeline database:

```bash
uv run mailroom-archive follow --sqlite /path/to/mailroom.db --name pipeline-main --once
uv run mailroom-archive follow --sqlite /path/to/mailroom.db --name pipeline-main
```

The follower uses `MAILROOM_ARCHIVE_TOKEN` and `--archive-url` (default
`http://127.0.0.1:8544`) to send events through the running API. It also needs Cassandra
access for the existing `cursors` table. Its Cassandra settings/keyspace must match the API.
It does not start another shard writer or modify the pipeline database.

Choose a stable `--name`, unique for that source database, and keep it on restarts. It
namespaces both event identities and checkpoints. Run only one follower with that name;
checkpoint ownership/leases are not implemented. Replacing the source with a different
database requires a different name. Do not routinely reset cursors or change names:
idempotency retention is 90 days, as in the foundation design.

Each pass reads pages of `--page-size` rows (default and maximum 500) and closes each
source snapshot before network work. `--overlap-seconds` (default 600) sets how far behind a
timestamp checkpoint the addenda and documents streams re-scan; both options apply alike in
continuous and `--once` mode. Checkpoints advance after every event from a source row is durably acknowledged,
including an API spool acknowledgement. HTTP/storage errors leave unacknowledged work for
replay. Continuous mode retries HTTP, SQL/storage and migration interruptions on its polling
loop; `--once` exits unsuccessfully on an error. Malformed JSON, inconsistent parent/document
identities and unsupported records stop the follower without skipping the source row.
An individual event larger than the API's 4 MiB limit must be addressed before progress can
continue; ordinary payload spilling over 16 KiB still happens in the archive writer.

Initial audit rows and judge attempts are retained alongside later addenda, including
rescores and resumed attempts. Each observed catalog revision includes the original fields
under `payload.catalog_snapshot`; updates sharing a timestamp are distinguished by content.
An observation's identity is its content hash, `updated_at` included, so the follower relies
on the pipeline bumping `updated_at` on every change, as its keyset cursor already does.
An observation older than the document's current stage is kept in the history but does not
move the current stage (design §6.5b).
An unchanged stage observation is not a new transition, and fast intermediate states between
polls can be missed. The source's timestamp representation must be consistent within each
cursor column, as it is in the pipeline's SQLite writer. The overlap window captures
late updates within that window; older backdated changes require an explicit reconciliation.

The CLI currently supports SQLite only. Arrival linking, trace sink integration, exact
trace-derived transitions, upstream audit-hash verification and training-label exports are
tracked in the [follow-on plan](superpowers/plans/2026-11-20-archive-following.md).
`verify doc` checks the archive chain and payloads; it does not yet verify upstream audit hashes.

## Trust zone

The archive holds full copies of what the pipeline sees: document bytes, senders, subjects
and extracted fields. Run it only on machines you control, and:

- keep the blob store, the spool and the Cassandra data directories on encrypted volumes
  (open-source Cassandra has no encryption at rest of its own);
- turn on client-to-node and node-to-node TLS for anything beyond the `single` profile;
- turn on Cassandra authentication (`PasswordAuthenticator`) and give the archive its own role;
- keep both API tokens secret, since reads expose document contents too.

## Seals, export and analysis

Run the sealer and the exporter on a schedule (cron, a systemd timer or `--every`), one of
each per keyspace, next to the API. A second sealer finds the first one's lease taken and
skips its pass (`busy`, exit 1); the exporter's lock holds only on one machine:

```bash
uv run mailroom-archive seal --every 600              # seal closed hours, 10 minutes after they close
uv run mailroom-archive export --every 300            # Parquet and Iceberg under warehouse/<keyspace>/
uv run mailroom-archive analyze -q A2                 # a standard query; --list shows them all
uv run mailroom-archive analyze --snapshots           # Iceberg snapshots, each with its export watermark
uv run mailroom-archive verify warehouse              # files, chains, hashes and seals, no Cassandra needed
uv run mailroom-archive verify seal 2026120714        # one hour's seals against the live feed
```

Each pass prints a JSON report. A single run exits 1 when something needs attention; with
`--every` the command keeps running and logs `archive_pass_failed` at error level instead, so
alert on that log line, or run single passes from cron or a timer to alert on exit codes.

`verify warehouse` expects the sealer to be running: a shard-hour with events and no seal
fails (`seals_overdue`) once it closed more than two hours ago and a later hour is exported.
Run `seal`, then `export`, to bring the seals in. Hours older than the first sealed hour (a
first export's backfilled history, or traffic from before the sealer ran) are only counted
(`hours_before_seal_coverage`). `analyze` exits 1 with a message, not a
traceback, until the first export holds events.

The feed keeps 14 days. An exporter more than 13 days behind fails with `ttl_risk`; one more
than 14 days behind (`feed_expired`) exports nothing and keeps its watermark, since events
whose feed rows have expired would otherwise be skipped for good. To accept that gap, delete
the cursor of every output more than 14 days behind; a pass stops while any output is, so with
both outputs on that is usually both (`DELETE FROM <keyspace>.cursors WHERE name IN
('exporter.events.parquet', 'exporter.events.iceberg')`). Then run `export --since <time>` from
the oldest hour you still want; to recover one output alone, add `--format parquet` or
`--format iceberg`. Documents touched since then are exported whole from their timelines; the
others wait for the full `doc_timeline` reconcile, which is not built yet. Each output keeps
its own cursor, so an output turned on later replays the 14 days the feed holds. An event
whose spilled payload is missing from the blob store is never exported without it: the pass
fails with `payload_missing` and the watermarks stay where that document was read until the
blob is restored. The warehouse holds
document content, so keep it on an encrypted volume like the blob store. Design, choices and
limits: [the analysis layer](superpowers/specs/2026-12-07-archive-analysis-layer.md).

## Dojo runs

The archive can hold copies of the Mailroom Dojo's runs: the append-only, hash-chained
`mailroom_record` runs that the engine writes and the Dojo scores. It is off by default.
Turn it on with `MAILROOM_ARCHIVE_DOJO_RUNS_ENABLED=true` and point
`MAILROOM_ARCHIVE_DOJO_RECORD_ROOT` at a record store. While it is off, `dojo sync` and
`dojo follow` exit 0 without connecting to anything, and the `dojo_*` tables stay empty.
The tables come from migrations `0003_dojo_runs` and `0004_dojo_run_lookups`, which
`schema migrate` applies either way.

```bash
uv run mailroom-archive dojo sync              # one pass; exit 1 if a run is refused or mismatched
uv run mailroom-archive dojo follow            # a pass every MAILROOM_ARCHIVE_DOJO_POLL_SECONDS
uv run mailroom-archive dojo verify <run_id>   # re-check an imported run from Cassandra alone
uv run mailroom-archive dojo runs --doc <sha256>               # indexed runs of a document, with status
uv run mailroom-archive dojo runs --day 2026-12-01 [--kind K]  # indexed runs created that UTC day
uv run mailroom-archive dojo reindex           # fill the lookups for runs imported before 0004
```

The follower reads the record store and never writes to it. For each run it checks the
seals, runs `verify_run`, and imports only a run that verifies. It copies each document's
chain up to the latest seal into `dojo_run_events_by_doc`. Each row keeps the stored line
byte for byte, so the archive can recompute every hash and link on its own. Before it marks
a run `imported`, it reads every chain back from Cassandra and checks it against the seal.
A run's state is in `dojo_runs.status`:

| Status | Meaning |
|---|---|
| `waiting` | no seal yet |
| `refused` | does not verify (failing problem kinds in `problems`), or the archive already holds a different run under that id |
| `pruned` | pruned in the record store; unpack it there to import it |
| `importing` | a pass is copying it, or one died part way (the next pass finishes it) |
| `mismatch` | the readback disagreed with the seal (`problems`); the next pass imports it again |
| `imported` | every chain up to `seal_n` matches the record |

`dojo verify` checks the run against the seal stored with it, not against the archive's
own document rows. The seal has to re-hash to the run's `seal_hash`, and every chain has to
end at the heads and the event count that seal commits. This proves that the rows, the seal and
the run row all agree. Someone who can rewrite all of them together can still forge a run, and only a
comparison with the record store would catch that.

Every write to `dojo_runs` is a lightweight transaction. It succeeds only if the row still has
the seal hash the follower last read. So two followers can never mix two different runs under
one id. Each claim also stores a fresh token, and every later write from that import needs the
token. So if two imports of the same run overlap, the later claim takes over and the earlier
import cannot overwrite the run's state. A follower that loses either race reports the run as
`busy` and tries again on its next pass. A document's head in `dojo_run_docs` only moves
forward, so an import bounded by an older seal that finishes late cannot pull it back. A run that differs from the one the archive already holds under that id is reported as
`refused`, and the archive's row and events stay as they are.

Two lookups index runs without scanning `dojo_runs`. `dojo_runs_by_doc` is keyed by the
document's content SHA-256 as bytes (the record's `doc_id`), the same key as `blobs` and
`sightings_by_sha`, so a document in the archive leads straight to the runs that processed it;
it lists newest first. `dojo_runs_by_day` is keyed by the UTC day of the run's `created_at`, with
the run's kind as the first clustering column: a day lists its runs grouped by kind, newest first
within each kind, and `--kind` narrows it to one. Both hold only values from the run header,
which never change for a run. The follower writes them after a clean readback and just before
it marks the run `imported`, so a run marked `imported` always has them. A run is indexed once
one of its imports reads back clean, and stays indexed: `dojo runs` lists each indexed run with
its current status from `dojo_runs`, which is `importing` when that last write was interrupted
and `mismatch` when a later seal failed its readback. The run-level `_run` chain is not a
document and gets no `dojo_runs_by_doc` row. Runs imported before `0004` get their lookups from
`dojo reindex`, which reads only the archive and takes each run's documents from the seal stored
with its `imported` row, never from the document rows a later import may be rewriting.

Events written after the latest seal wait for the next seal. The record package is the
optional `dojo` extra, pinned to one `mailroom-dojo` commit in `pyproject.toml`
(`[tool.uv.sources]`). The dev group installs it, so the tests always have it.

## Tests

```bash
uv run pytest tests/unit                                   # no Docker needed
CASSANDRA_HOSTS=127.0.0.1 uv run pytest -m integration     # single profile running
ARCHIVE_PROFILE=small CASSANDRA_HOSTS=127.0.0.1 uv run pytest tests/fault -m fault
```

There is no hosted CI. Before merging, run `uv run ruff check .`, the unit suite and the
integration suite on the `single` profile, and quote each result in the pull request. A change
to the write path, the spool or the Cassandra session also needs the fault suite on the `small`
profile; a pull request that skips it says so.

The fault tests stop and start the `mailroom-archive-cassandra-2-1` and `-3-1` containers.
To run Docker-backed tests on another machine, set `ARCHIVE_VM_HOST` to its SSH alias and use
`scripts/vm.sh sync | up <profile> | run <command> | down`. The script only touches this
project's containers, and stops if any other container on that host stops running.
