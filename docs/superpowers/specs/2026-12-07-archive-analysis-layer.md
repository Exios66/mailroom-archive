# mailroom-archive: the analysis layer (exporter, sealer, warehouse, analyze)

- **Date:** 2026-12-07
- **Status:** built on branch, awaiting owner review
- **Builds on:** [the archive design](2026-11-20-mailroom-archive-design.md), §6.4 (`events_by_time`,
  `seals`, `cursors`), §7.5 (integrity checks), §8 (analysis). This is plan 3 of the
  [foundation plan](../plans/2026-11-20-archive-foundation.md)'s list, minus the parts named
  under "Not built yet".

This note records what was built, the choices behind it, and what each choice costs. Section
numbers (§) refer to the archive design.

## 1. What it does

```
 shard writer ──► doc_timeline (history, current state)
              └─► events_by_time (ingest feed, 14-day TTL)
                        │
          ┌─────────────┼──────────────────────────────┐
          ▼             ▼                              ▼
   sealer (hourly)   exporter (every 5 min)       verify seal <bucket>
   seals table       ├─► Parquet: events/, seals/, _manifest.json
                     └─► Iceberg: archive.events, archive.seals (SQLite catalog)
                                   │
                                   ▼
                     analyze (DuckDB views, A1–A8 + A1b, time travel)
                     verify warehouse (no Cassandra needed)
```

| Command | Does |
|---|---|
| `mailroom-archive seal [--every 600] [--since ISO]` | Seals closed ingest hours; late events get late seals |
| `mailroom-archive export [--every 300] [--format parquet\|iceberg\|both] [--since ISO]` | Incremental export to the warehouse |
| `mailroom-archive analyze [-q A1..A8, A1b \| --sql …] [--source parquet\|iceberg] [--snapshot ID \| --as-of ISO] [--snapshots]` | DuckDB over the warehouse; no query opens the `duckdb` shell |
| `mailroom-archive verify seal <YYYYMMDDHH>` and `GET /v1/verify/seal/{bucket}` | Recomputes one hour's seals from the live feed |
| `mailroom-archive verify warehouse [--source parquet\|iceberg\|all] [--snapshot ID]` | Verifies the warehouse alone: files, chains, event hashes, seals, and that both outputs agree |

Settings: `MAILROOM_ARCHIVE_WAREHOUSE_DIR` (default `./warehouse`; each keyspace exports under
its own folder, `warehouse/archive/`, `warehouse/archive_sim/`) and
`MAILROOM_ARCHIVE_EXPORT_FORMAT` (`parquet`, `iceberg` or `both`; default `both`).

No table or column was added: the layer uses the `events_by_time`, `seals` and `cursors`
tables already in the schema, so no migration is needed.

## 2. The exporter: incremental, idempotent, reconciled

**Watermark.** Each output keeps its own cursor, `exporter.events.parquet` and
`exporter.events.iceberg`, holding a microsecond watermark: every feed row with an ingest
time at or before it has been read for that output at least once. A pass reads from the
oldest watermark `− 5 min` (re-scan: timeuuids minted slightly before a slow write become
visible late) to `now − 2 min` (settle: writes still in flight are left for the next pass),
one ingest hour at a time, and after each hour moves every output's watermark up to it. The
one move back: no watermark stays past an event held back for its payload (below). An output with no watermark (turned on later, or restored empty) starts where a first
run does, so it replays everything the feed still holds. A crash between a write and the
cursor update re-reads that hour, and dedupe makes the re-read a no-op.

**Dedupe key.** `(doc_id, seq)`, the event's identity in the chain. Before writing, each
output is asked which of the touched documents' keys it already holds; only missing rows are
written. Outputs are checked separately, so turning Iceberg on later fills it from the
timelines without rewriting the Parquet files (tested). Documents with no feed row in the
last 14 days are not in that replay: they wait for the full `doc_timeline` reconcile, which
is not built yet.

**Source of truth.** The feed only says *which documents moved*; rows are built from
`doc_timeline`, the chained record. For each touched document, every event up to the chunk's
end that an output lacks is written. That backfills any hole in a document, wherever it is
(§7.5). A backfilled row is flagged `feed_backfilled = true`: no feed row was visible for it
when it was exported. For an event older than the window the feed is asked directly, so a row
whose feed row exists is never mislabelled. If a feed row disagrees with the timeline
(another `event_id` or `event_hash`), the timeline wins and `feed_mismatch` fails the pass.
The head is read before the rows: both are written in one single-partition batch, so a head
past the last row (or a head above 0 over no rows at all) means rows are missing, and
`head_ahead` fails the pass. An event whose spilled payload the blob store cannot supply is
never written without it: it and the later events of its document are held back
(`payload_missing` fails the pass), the walk stops, and every watermark is kept before the
window that brought its document in, so each pass reads that document again and the pass after the blob is
restored exports them. A snapshot written in a chunk that held an event back records the last
completed watermark, not the chunk's end.

**Reconciliation.** Every pass compares, for each whole closed hour in the window and the six
hours before it, the feed's event ids per hour with each output's. Feed rows an output lacks
(a feed write that became visible after its window, for a document with no later traffic)
are exported on the spot (`repaired`). Rows in the warehouse with no feed row are counted as
`warehouse_only` when backfilled (a lost feed write, expected) and as `unexplained` otherwise,
which fails the pass.

**Expiry guard.** The feed keeps 14 days. A watermark more than 13 days old sets `ttl_risk`
and fails the pass, a day before rows can expire unexported. Once the window would start past
the 14 days (`feed_expired`), the pass exports nothing and holds the watermark: walking on
would move it over events whose feed rows are gone. A person decides what then
(`docs/running.md`). The first run starts as far back
as the feed still holds whole hours (14 days less an hour) unless `--since` says otherwise; so
does the sealer's.

**One writer.** Each output has a file lock (`flock`) on its folder; a second exporter fails
fast. One exporter runs per keyspace, as one shard writer does.

The pass report (JSON, one line per pass) carries every count above; the exit code is 1 when
the pass is not ok, so a scheduler or alert can act on it.

## 3. Storage: Parquet, Iceberg, or both

### 3.1 One schema, versioned

`export/schema.py` declares the Arrow schemas explicitly: names, types and nullability. The
`events` grain is one row per `(doc_id, seq)`; hashes are lowercase hex; `occurred_us` keeps
the exact hashed integer beside the `occurred_at` timestamp; `ingested_at` comes from the
`event_id`; `feed_shard` is the seal's shard, so seals verify from the warehouse. Every
Parquet file carries `mailroom_archive.dataset` and `mailroom_archive.schema_version` in its
metadata, the manifest records the version per dataset, and each Iceberg table has a
`mailroom.schema_version` property. The exporter refuses to write into a dataset or table of
another version (`SchemaDrift`): mixing versions silently is how a column changes meaning under
an analyst. Evolution rules are in the module docstring: an added nullable column is a version
bump that `union_by_name` readers tolerate; anything else is a bump plus a rewrite.

### 3.2 Plain Parquet (`parquet`)

```
warehouse/archive/
  events/date=YYYY-MM-DD/hour=HH/part-<uuid>.parquet   ingest hour, UTC
  seals/date=YYYY-MM-DD/part-<uuid>.parquet
  _manifest.json                                        every file: dataset, version, rows, bytes, sha256
  views.sql                                             DuckDB views (manifest files, portable)
```

- zstd level 3, row groups of at most 500,000 rows, statistics on, rows sorted by
  `(doc_id, seq)` so per-document reads skip row groups.
- Atomic file writes: temp name, fsync, rename, then the manifest (itself replaced
  atomically). A replacement saves its intent (new path, old paths) in the manifest before
  writing, so a crash leaves either the old parts or the new one, never both; the replaced
  parts' folders are synced before the intent is cleared. `recover()` at the start of each
  pass finishes or abandons such a replacement, adopts complete files that were renamed but
  not listed (only if their schema matches), deletes temp files, and leaves any foreign file
  for a person (reported, and failed by `verify`). It looks only in `events/` and `seals/`,
  never in the Iceberg output's folder. No crash can leave a listed file missing, so one that
  is missing was removed by something else: it moves to the manifest's `lost` list, logged
  at error level, and `verify` fails `files_present` until a person restores the file (the
  next pass takes it back only if its size, rows and SHA-256 match the lost record; a file that
  differs stays foreign) or removes its `lost` entry. Each directory a write creates is synced
  into its parent, so a crash cannot lose a listed part's folder entry.
- Compaction: a closed hour (past the re-scan and reconcile windows) written as several parts
  becomes one sorted file. It reads the hour in memory, so hours over 512 MiB stay in parts
  and are counted as `compaction_skipped`.

Best for: portability. Any tool that reads Parquet reads it, a copy of the folder is a
complete warehouse, and the manifest's SHA-256 per file makes the copy verifiable.

### 3.3 Apache Iceberg (`iceberg`)

- Catalog: pyiceberg's `SqlCatalog` on a SQLite file, `warehouse/archive/iceberg/catalog.db`;
  table files under the same folder. No catalog server.
- `archive.events`: format v2, partitioned by `hour(ingested_at)` (the same hour that seals
  the events), sort order `(doc_id, seq)`, zstd Parquet data files, 128 MiB target size.
  `archive.seals`: unpartitioned, appended (seals are never rewritten).
- Every export chunk is one `append`, so one snapshot: readers see all of a chunk or none.
  Each snapshot records the watermark it brought the table to
  (`mailroom.export.watermark_us`), so `analyze --snapshots` shows what each snapshot
  contained, and `--snapshot` or `--as-of` reads the table exactly as it was. A new seal
  goes to an output only once that output holds every event the feed shows for the seal's
  shard-hour: the exporter reads that shard-hour from the feed, writes any event the output
  lacks first (a row that landed after its hour was reconciled, or an hour before a first
  run's window), and holds the seal back if it still cannot, or if the feed holds fewer rows
  for that shard-hour than its seals count (`seals_withheld` fails the pass). Seals of hours
  the feed no longer holds whole (past its 14 days) are not exported: nothing can show their
  events are all there. So the seals snapshot paired with an events snapshot (the one current until the
  events table next moved) never covers events that snapshot lacks. A seal once exported is
  never dropped or changed, in either output.
- Compaction is one copy-on-write `overwrite` of a closed hour. Nothing writes delete files,
  so every snapshot's data is plain Parquet; the reader and the verifier check this and refuse
  a snapshot that has them.
- `analyze` and `verify` plan a snapshot's files with pyiceberg and read them with DuckDB's
  `read_parquet`. That needs no DuckDB extension (the `iceberg` extension is downloaded at
  run time, which an offline or locked-down machine cannot do); where it can be installed,
  DuckDB's own `iceberg_scan` reads the same tables.
- The catalog's warehouse location is an unencoded `file://` path: pyiceberg's file IO does
  not percent-decode one, so an encoded root (a space or `%` in it) put data files in a
  sibling directory. A root may not contain `?` or `#`.

Best for: safe concurrent reading, time travel, and schema evolution through table metadata,
and it is what most query engines (Spark, Trino, Snowflake, DuckDB) now read natively.

### 3.4 Both (`both`, the default)

Both outputs get the same rows; `verify warehouse --source all` checks each and then checks
that they hold the same `(doc_id, seq, event_hash)` set. **Cost:** the exported data is stored
twice (the warehouse holds no other copy of the payloads, so roughly double the export disk).
`iceberg` alone avoids that, since Iceberg's data files are Parquet already: use `parquet`
or `both` when a plain, catalog-free folder is wanted for hand-off.

## 4. Seals

**Tree.** RFC 6962 structure: leaves are `SHA-256(0x00 ‖ event_hash)`, nodes
`SHA-256(0x01 ‖ left ‖ right)`, split at the largest power of two below n. Domain separation
stops a node passing as a leaf, and the split gives one tree per leaf count without
duplicating the odd leaf (the weakness where `[a, b, c]` and `[a, b, c, c]` share a root).
Audit paths (`inclusion_proof`, `verify_inclusion`) prove one event is in a sealed hour with
log₂(n) hashes. Leaves are ordered by timeuuid timestamp, then the uuid's bytes, defined in
`core/buckets.py`, so every verifier orders them the same way whatever the store returns.

**Hour seals.** For each of the 16 feed shards, an hour is sealed 10 minutes after it closes:
count, first and last event, Merkle root, the previous seal's hash for that shard, and
`seal_hash` over all of them (canonical JSON, `seal_version: s1`). Empty shard-hours are sealed
too, so "nothing was written" is as provable as "these events were written". A seal is
appended in two lightweight transactions. First the shard's head cursor moves from the head
the pass read to the new seal (`IF position = ?`), carrying the whole seal; then the seal row
is inserted (`IF NOT EXISTS`). Only one writer can move a head on from a given seal, so a pass
that read a head someone has since moved (one that outlived its lease while paused) is
refused before it writes anything (`conflicts`), and the chain cannot fork. A crash between
the two writes leaves the seal in the cursor, and the next pass inserts it from there
(`heads_replayed`); a stored seal is never replaced. Each pass also checks every stored seal
near the head: a shard where two seals name one predecessor is a fork and is never extended
(`forks`), and seals stored past the cursor move it to the real head (`heads_repaired`). One
pass runs at a time: it holds a lease (a row of `cursors` written only by lightweight
transactions, with a 10-minute TTL, renewed after each hour), and a pass that finds the lease
taken does nothing and reports `busy`. The lease saves duplicate work; the chain's safety
rests on the head cursor alone.

**Late seals.** The hour seal does not list its events (an hour can hold too many ids for one
row), so the sealer finds late events by subset: rows written (Cassandra `WRITETIME`) after,
or up to a minute before, the hour seal's read, whose removal makes the rest recompute to the
hour seal's root and count. The rows written after the seal are tried first, at any count;
only when they do not fit is every subset of the right size tried, and only while there are at
most 4,096 of them. Those get a late seal (`seal_no` 1, 2, …) that lists their ids.
Hours sealed in the last six hours are re-checked each pass. Rows an earlier late seal
names must still match it before they are set aside. When no subset fits, the hour no longer
matches its seal: the sealer reports it and never re-seals.

**Verification** runs the same pure functions three ways: `verify seal` against the live feed,
and `verify warehouse` against the Parquet files or an Iceberg snapshot. It checks each seal's
hash, every root, coverage (an event no seal covers fails), seal numbering, that no seal
names a shard outside the feed, and that each shard's seals form one chain with no fork.
`verify seal` reads the seals of the day before, the hour's own day and the day after, since a
late seal of 23:00 is chained after the next day's first seals.
Because the sealer seals every shard of every closed hour, empty ones included, `verify
warehouse` also fails a shard-hour that holds events but has no seal (`seals_overdue`) once
the hour closed more than two hours ago and the warehouse holds a later hour, with events or
only the seals of empty shard-hours. The newest exported hour is never required, since the
warehouse cannot tell whether it was exported in full; other unsealed shard-hours are counted
as `hours_not_yet_sealed`. Hours before the earliest sealed hour are outside the sealer's
coverage (a first export writes each document's whole timeline, older than the feed keeps, and
the sealer cannot seal what the feed no longer holds): they are counted as
`hours_before_seal_coverage` and do not fail. A warehouse with events and no seals at all has
no coverage to start from, and fails unless all its events are in one hour. A backfilled event is
sealed only if its feed row landed after export, so for each shard-hour the warehouse check
takes every backfilled event a late seal lists as sealed and tries each choice of the others
that the seals' event counts allow. More than 4,096 choices are not searched: the shard-hour
is counted as `seal_roots_undecided`, which does not fail, while its seals' other checks (each
seal's hash, the numbering, every late seal's events and root) still run and still fail it.

## 5. The analysis model

The views form a small star around one fact table. Each has a stated grain:

| View | Kind | Grain |
|---|---|---|
| `events` | fact | `(doc_id, seq)` |
| `stage_changes`, `node_visits`, `corrections` | typed facts (payload fields as columns) | `(doc_id, seq)` |
| `documents` | dimension: latest values per document, arrival time, head, event count | `doc_id` |
| `seals` | fact | `(bucket, shard, seal_no)` |
| `seal_coverage` | check: sealed counts against exported events; matches when the sealed count lies between the feed rows and the feed rows plus the backfilled ones | `(bucket, shard)` |

Sessions run in UTC, matching the partitions. Typed views keep `date` and `hour` so filters on
them prune files. Parquet views list events and seals from one manifest version, read again
after the files are checked and retried while a writer keeps saving it (an error after five
changed reads), so a compaction landing mid-listing never drops a partition and new seals are
never paired with older events; an Iceberg session reads one pair of snapshots. A1 to A8 are the design's standard queries (§8.3), adapted to these views;
tests run each over both sources and check the answers against the generated traffic. A1
counts arrivals by when they happened, as the design says; A1b, added here, counts them by
archive ingest time, so a backlog replayed late shows as current load. A3
picks each document's current stage as the archive does (design §6.5b): the newest
observation in whole milliseconds, then the later `seq`, so a replayed older stage change does
not count as the current stage. A3 keeps the design's 30-day partition filter, so a document
whose last stage change is older than that drops out of it; `documents` has every document.

## 6. Trade-offs and known limits

- **Denormalized columns.** `doc_type`, `stage` and `channel` are the values at write time,
  from the feed row. `matter_id` is the document's current value at export, because the feed
  row does not carry it; adding it is a schema change for the migrations framework. For a
  backfilled row (no feed row), all four come from the document's current state.
- **`documents` is derived from `events`**, not from the daily `documents_current` snapshot of
  §8.1, which needs a full scan of `doc_timeline` and is not built yet.
- **A delayed feed row** (one that becomes visible after its window) is exported by
  reconciliation if it appears within six hours. **A lost feed write for a document that never
  changes again** is not found at all, at any age: the export and reconciliation both pick
  documents from visible feed rows, and that document has none. Finding it needs a full
  reconcile of `doc_timeline.head_seq` against the warehouse (a token-range scan), not built
  yet.
- **Late seals beyond six hours** are not written automatically; `verify` reports those events
  as unsealed.
- **Seals prove the feed, not the timeline.** An event whose feed row was lost is exported
  (backfilled) but sealed by no seal. `verify warehouse` counts these
  (`events_without_feed_row`) and does not fail on them.
- **Seal coverage starts at the earliest sealed hour in the warehouse.** The warehouse does
  not know when the sealer started, so the earliest hour it holds seals for stands in. Losing
  the earliest hours' seals for every shard would move that start later and exempt those hours;
  the file checks (manifest digests, the Iceberg snapshot's files) are what catch a removed
  seal file.
- **The chain head is not anchored outside the archive.** Someone able to rewrite every seal
  from some point on could forge a consistent chain. Publishing the latest seal hash
  elsewhere (a log, a signed note) closes that, and is a follow-up.
- **Iceberg maintenance** is not automatic: snapshots accumulate (that is what time travel
  reads), and files orphaned by a crash mid-write are not removed. pyiceberg's
  `expire_snapshots` and an orphan sweep are follow-ups. The SQLite catalog serves one writer
  on one machine, which is the deployment here.
- **Compaction is in memory**, bounded at 512 MiB per hour.
- **Single exporter and single sealer per keyspace**, enforced by a file lock for the exporter
  (so exporters on two machines are not kept apart) and by a lease in Cassandra for the sealer,
  whose appends are also fenced on each shard's head cursor.
- **Privacy.** Exported payloads hold document content: the warehouse sits in the trust zone
  (§3) and belongs on an encrypted volume, like the blob store and the spool.

## 7. How it is tested

- Unit (no Cassandra): Merkle golden values and properties; seals, late seals, chains and
  tamper cases; the sealer across closed and open hours, crash resume, late events and
  altered rows; the exporter's re-runs, overlap, settle, backfill, late feed rows, altered feed
  rows, spilled payloads present and missing, compaction, seals export and its timing, the TTL
  guard and the expired-feed hold, missing timeline rows, lock, schema drift, foreign files,
  crash recovery (including a replacement interrupted on either side of its new file) and
  tampered files and rows (including hash columns that are not hex); Iceberg parity,
  snapshots and watermarks, time travel, compaction without delete files, drift, a sink added
  later, a root that needs percent-encoding; every view and query over both sources, A3's
  ordering and the coverage view with backfilled rows; the command line and the seal API route.
- The analysis tests mint event ids from a pinned ingest clock (20 minutes into the previous
  hour), so their results do not depend on the wall clock's minute.
- Integration (Cassandra 5.0, `-m integration`): timeuuid window bounds against Cassandra's
  own ordering, the seal and chain-head round trip, and writer → sealer → exporter → both
  outputs verifying on their own.
- Each guarded behaviour was mutated once, or its test was run on the code before the fix,
  and a test went red (24 of 24).

## 8. Not built yet

`documents_current`, `trace_io` and `arrivals` exports; `import-mailroom-warehouse` (§8.4);
exporter and sealer metrics (they run as separate processes from the API's `/metrics`);
Iceberg snapshot expiry and orphan cleanup; the full `doc_timeline` reconcile; anchoring the
seal chain head.
