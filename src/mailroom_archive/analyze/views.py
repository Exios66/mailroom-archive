"""The analysis model: DuckDB views over the warehouse, and the standard queries A1 to A8 (plus A1b).

The views form a small star around one fact table:

| View | Kind | Grain (unique key) | Built from |
|---|---|---|---|
| `events` | fact | `(doc_id, seq)` | `events/` Parquet (or the Iceberg table), by ingest `date`, `hour` |
| `stage_changes` | fact, typed | `(doc_id, seq)` | `events` where kind = stage_changed |
| `node_visits` | fact, typed | `(doc_id, seq)` | `events` where kind = node_visit |
| `corrections` | fact, typed | `(doc_id, seq)` | `events` where kind = correction |
| `documents` | dimension | `doc_id` | latest denormalized values per document in `events` |
| `seals` | fact | `(bucket, shard, seal_no)` | `seals/` Parquet (or the Iceberg table) |
| `seal_coverage` | check | `(bucket, shard)` | sealed counts against exported feed events |

Every typed view keeps `date` and `hour` so a filter on them prunes files. Session time zone is
UTC: partitions and buckets are UTC, so `date_trunc` and `::DATE` agree with them.

Two sources give the same views. `parquet` reads the files the manifest lists, each named
under `archive_root`, so the SQL works unchanged on any copy of the folder (change
`archive_root`); a part being replaced is left out once its replacement has landed, so a
compaction never shows its rows twice, and events and seals are listed from one manifest
version, retried if a writer saved a new one meanwhile. `iceberg` reads one
Iceberg snapshot: pyiceberg plans the snapshot's data files and the views read exactly those,
so a session sees one consistent table state, and `--snapshot` or `--as-of` travels back in
time. Planning in Python needs no DuckDB extension; DuckDB's own `iceberg_scan` works on the
same tables where that extension can be installed.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

HIVE_HOURLY = "hive_partitioning = true, hive_types = {'date': DATE, 'hour': INTEGER}, union_by_name = true"
HIVE_DAILY = "hive_partitioning = true, hive_types = {'date': DATE}, union_by_name = true"


def _root_literal(root: str) -> str:
    return "'" + root.replace("'", "''") + "'"


def _events_parquet(rels: list[str]) -> str:
    return f"""
-- fact: one row per event, grain (doc_id, seq); date/hour are the ingest hour (UTC)
CREATE OR REPLACE VIEW events AS
SELECT * FROM read_parquet({_rooted(rels)}, {HIVE_HOURLY});
"""


def _rooted(rels: list[str]) -> str:
    """Manifest paths, each under the archive_root variable, so the views move with a copy."""
    return "[" + ", ".join(f"getvariable('archive_root') || {_root_literal('/' + r)}" for r in rels) + "]"


MANIFEST_READ_ATTEMPTS = 5


class ManifestBusy(RuntimeError):
    """The manifest changed on every attempt to list its parts: a writer is busy; run again."""


def manifest_parts(root: Path) -> dict[str, list[str]]:
    """The parts that hold each dataset's rows now, all from one manifest version.

    The files are checked against the manifest they were listed from: a replacement can land,
    delete the parts it replaces and save a new manifest while the files are checked, and a
    listing from the older manifest would then drop that partition without a word. So the
    manifest is read again after the check, and the listing is retried until it is unchanged
    (`ManifestBusy` after `MANIFEST_READ_ATTEMPTS`). Events and seals come from the same
    version, so the views never pair new seals with older events."""
    from ..export.warehouse import MANIFEST

    path = Path(root) / MANIFEST
    for _ in range(MANIFEST_READ_ATTEMPTS):
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            return {}
        parts = _live_parts(Path(root), json.loads(raw))
        try:
            again = path.read_bytes()
        except FileNotFoundError:
            again = None
        if again == raw:
            return parts
    raise ManifestBusy(
        f"{path} changed {MANIFEST_READ_ATTEMPTS} times while its parts were listed; run again"
    )


def _live_parts(root: Path, m: dict) -> dict[str, list[str]]:
    """One manifest's parts by dataset. During a replacement (or after a crash in one) the
    manifest lists both the new part and the parts it replaces, and a glob would also see both,
    so the replaced parts are left out once the new one exists. Files missing from disk are left
    out too (verify reports them)."""
    superseded = {
        old
        for new, olds in m.get("replacing", {}).items()
        if new in m["files"] and (root / new).exists()
        for old in olds
    }
    parts: dict[str, list[str]] = {}
    for r, f in sorted(m["files"].items()):
        if r not in superseded and (root / r).exists():
            parts.setdefault(f["dataset"], []).append(r)
    return parts


def _events_iceberg(files: list[str]) -> str:
    return f"""
-- fact: one row per event, grain (doc_id, seq); one Iceberg snapshot's data files
CREATE OR REPLACE VIEW events AS
SELECT *, CAST(ingested_at AS DATE) AS date, CAST(hour(ingested_at) AS INTEGER) AS hour
FROM read_parquet({_list(files)}, union_by_name = true);
"""


def _seals_iceberg(files: list[str]) -> str:
    return f"""
-- fact: one row per seal, grain (bucket, shard, seal_no); one Iceberg snapshot
CREATE OR REPLACE VIEW seals AS
SELECT *, CAST(strptime(left(bucket, 8), '%Y%m%d') AS DATE) AS date
FROM read_parquet({_list(files)}, union_by_name = true);
"""


def _list(files: list[str]) -> str:
    return "[" + ", ".join(_root_literal(f) for f in files) + "]"


TYPED_VIEWS = """
-- typed facts; date and hour kept so callers can prune partitions
CREATE OR REPLACE VIEW stage_changes AS
SELECT date, hour, doc_id, seq, occurred_at, ingested_at, doc_type, channel, sim_run_id,
       payload ->> '$.from_stage'                                   AS from_stage,
       payload ->> '$.to_stage'                                     AS to_stage,
       coalesce(CAST(payload ->> '$.observed' AS BOOLEAN), false)   AS observed
FROM events
WHERE kind = 'stage_changed';

CREATE OR REPLACE VIEW node_visits AS
SELECT date, hour, doc_id, seq, occurred_at, doc_type, sim_run_id,
       payload ->> '$.node'                                AS node,
       payload ->> '$.status'                              AS status,
       payload ->> '$.outcome'                             AS outcome,
       payload ->> '$.model'                               AS model,
       CAST(payload ->> '$.latency_ms'        AS DOUBLE)   AS latency_ms,
       CAST(payload ->> '$.prompt_tokens'     AS BIGINT)   AS prompt_tokens,
       CAST(payload ->> '$.completion_tokens' AS BIGINT)   AS completion_tokens,
       CAST(payload ->> '$.cost_usd'          AS DOUBLE)   AS cost_usd
FROM events
WHERE kind = 'node_visit';

CREATE OR REPLACE VIEW corrections AS
SELECT date, hour, doc_id, seq, occurred_at, doc_type,
       CAST(payload ->> '$.corrects_seq' AS INTEGER)    AS corrects_seq,
       payload ->> '$.field_path'                       AS field_path,
       payload ->  '$.old_value'                        AS old_value,
       payload ->  '$.new_value'                        AS new_value,
       payload ->> '$.reason'                           AS reason,
       payload ->> '$.origin'                           AS origin,
       coalesce(CAST(payload ->> '$.release' AS BOOLEAN), false) AS release
FROM events
WHERE kind = 'correction';

-- dimension: one row per document, as of the latest exported event
CREATE OR REPLACE VIEW documents AS
SELECT doc_id,
       arg_max(matter_id, seq)                       AS matter_id,
       arg_max(doc_type, seq)                        AS doc_type,
       arg_max(stage, seq)                           AS stage,
       arg_max(channel, seq)                         AS channel,
       arg_max(sim_run_id, seq)                      AS sim_run_id,
       min(occurred_at) FILTER (WHERE kind = 'arrived') AS arrived_at,
       max(occurred_at)                              AS last_event_at,
       max(seq)                                      AS head_seq,
       arg_max(event_hash, seq)                      AS head_hash,
       count(*)                                      AS events
FROM events
GROUP BY doc_id;
"""


def _seals_parquet(rels: list[str]) -> str:
    return f"""
-- fact: one row per seal, grain (bucket, shard, seal_no)
CREATE OR REPLACE VIEW seals AS
SELECT * FROM read_parquet({_rooted(rels)}, {HIVE_DAILY});
"""


COVERAGE_VIEW = """
-- check: sealed event counts against the exported events. A row exported from doc_timeline
-- because its feed row was missing (feed_backfilled) is sealed if the feed row landed later
-- and unsealed if it was lost, so a shard-hour matches when the sealed count lies between the
-- feed rows alone and the feed rows plus the backfilled ones (verify warehouse decides which).
CREATE OR REPLACE VIEW seal_coverage AS
WITH sealed AS (
    SELECT bucket, shard, sum(event_count) AS sealed_events, count(*) AS seals
    FROM seals GROUP BY ALL
), exported AS (
    SELECT strftime(ingested_at, '%Y%m%d%H') AS bucket, feed_shard AS shard,
           count(*) FILTER (WHERE NOT feed_backfilled) AS exported_events,
           count(*) FILTER (WHERE feed_backfilled)     AS backfilled_events
    FROM events GROUP BY ALL
)
SELECT coalesce(s.bucket, e.bucket) AS bucket,
       coalesce(s.shard, e.shard)   AS shard,
       coalesce(s.seals, 0)         AS seals,
       coalesce(s.sealed_events, 0) AS sealed_events,
       coalesce(e.exported_events, 0) AS exported_events,
       coalesce(e.backfilled_events, 0) AS backfilled_events,
       coalesce(s.sealed_events, 0) BETWEEN coalesce(e.exported_events, 0)
           AND coalesce(e.exported_events, 0) + coalesce(e.backfilled_events, 0) AS matches
FROM sealed AS s FULL OUTER JOIN exported AS e USING (bucket, shard);
"""

QUERIES: dict[str, tuple[str, str]] = {
    "A1": (
        "ingest rate per minute by channel, last 24 hours",
        """
SELECT date_trunc('minute', occurred_at) AS minute, channel, count(*) AS arrivals
FROM events
WHERE kind = 'arrived'
  AND date >= current_date - 1
  AND occurred_at >= now() - INTERVAL 24 HOUR
GROUP BY ALL
ORDER BY minute, channel""",
    ),
    "A1b": (
        "ingest rate per minute by channel, last 24 hours, by archive ingest time",
        """
-- A1 counts arrivals when they happened (design 8.3); this counts them when the archive got
-- them, so a backlog replayed late shows up as load now rather than in the past
SELECT date_trunc('minute', ingested_at) AS minute, channel, count(*) AS arrivals
FROM events
WHERE kind = 'arrived'
  AND date >= current_date - 1
  AND ingested_at >= now() - INTERVAL 24 HOUR
GROUP BY ALL
ORDER BY minute, channel""",
    ),
    "A2": (
        "time from arrival to terminal stage, percentiles by document type",
        """
WITH arrivals AS (
    SELECT doc_id, min(occurred_at) AS arrived_at FROM events WHERE kind = 'arrived' GROUP BY doc_id
), terminal AS (
    SELECT doc_id, doc_type, min(occurred_at) AS done_at, arg_min(to_stage, occurred_at) AS outcome
    FROM stage_changes WHERE to_stage IN ('archived', 'failed') GROUP BY doc_id, doc_type
)
SELECT t.doc_type, t.outcome, count(*) AS docs,
       quantile_cont(epoch(t.done_at - a.arrived_at), [0.5, 0.95, 0.99]) AS seconds_p50_p95_p99
FROM terminal AS t JOIN arrivals AS a USING (doc_id)
GROUP BY ALL
ORDER BY t.doc_type, t.outcome""",
    ),
    "A3": (
        "documents stuck: latest stage not terminal, older than 1 hour, changed in the last 30 days",
        """
WITH latest AS (
    -- design 6.5b: the newest observation wins (whole milliseconds), then the later seq.
    -- epoch_ms rounds to the nearest millisecond; integer division truncates, as the rule needs
    SELECT doc_id,
           arg_max(to_stage, (epoch_us(occurred_at) // 1000, seq))    AS stage,
           arg_max(occurred_at, (epoch_us(occurred_at) // 1000, seq)) AS stage_at,
           arg_max(doc_type, seq)                                     AS doc_type
    FROM stage_changes
    WHERE date >= current_date - 30
    GROUP BY doc_id
)
SELECT doc_id, doc_type, stage, stage_at
FROM latest
WHERE stage IN ('inbox', 'processing', 'classified', 'review') AND stage_at < now() - INTERVAL 1 HOUR
ORDER BY stage_at
LIMIT 500""",
    ),
    "A4": (
        "duplicate content: the same bytes arriving more than once",
        """
SELECT payload ->> '$.content_sha256' AS content_sha256,
       count(*) AS arrivals, count(DISTINCT doc_id) AS docs,
       list(DISTINCT channel ORDER BY channel) AS channels,
       min(occurred_at) AS first_seen, max(occurred_at) AS last_seen
FROM events
WHERE kind = 'arrived'
  AND payload ->> '$.content_sha256' IS NOT NULL  -- no hash says nothing about the bytes
GROUP BY 1
HAVING count(*) > 1
ORDER BY arrivals DESC
LIMIT 100""",
    ),
    "A5": (
        "node cost and latency by model, last 7 days",
        """
SELECT node, model, count(*) AS visits, sum(cost_usd) AS cost_usd,
       quantile_cont(latency_ms, 0.95) AS p95_latency_ms,
       avg(prompt_tokens + completion_tokens) AS avg_tokens,
       avg(CASE WHEN outcome = 'retry' THEN 1 ELSE 0 END) AS retry_rate
FROM node_visits
WHERE date >= current_date - 7 AND occurred_at >= now() - INTERVAL 7 DAY
GROUP BY ALL
ORDER BY cost_usd DESC NULLS LAST""",
    ),
    "A6": (
        "corrections: which fields reviewers change most, by document type",
        """
SELECT doc_type, field_path, count(*) AS corrections, count(DISTINCT doc_id) AS docs
FROM corrections
GROUP BY ALL
ORDER BY corrections DESC
LIMIT 50""",
    ),
    "A7": (
        "offline chain linkage: broken links only (hashes are recomputed by verify warehouse)",
        """
WITH ordered AS (
    SELECT doc_id, seq, prev_hash, event_hash,
           lag(event_hash) OVER (PARTITION BY doc_id ORDER BY seq) AS expected_prev,
           lag(seq)        OVER (PARTITION BY doc_id ORDER BY seq) AS prev_seq
    FROM events
)
SELECT doc_id, seq, prev_seq
FROM ordered
WHERE (seq = 1 AND prev_hash <> '')
   OR (seq > 1 AND (prev_seq IS DISTINCT FROM seq - 1 OR prev_hash IS DISTINCT FROM expected_prev))""",
    ),
    "A8": (
        "simulator run summary: throughput by run (ingest time)",
        """
SELECT sim_run_id,
       count(*) FILTER (WHERE kind = 'arrived') AS docs,
       count(*) AS events,
       count(*) / nullif(epoch(max(ingested_at) - min(ingested_at)), 0) AS events_per_sec
FROM events
WHERE sim_run_id IS NOT NULL
GROUP BY sim_run_id
ORDER BY sim_run_id""",
    ),
}


SOURCES = ("parquet", "iceberg")


@dataclass(frozen=True)
class IcebergState:
    events_snapshot: int | None
    seals_snapshot: int | None
    events_files: list[str]
    seals_files: list[str]
    watermark_us: int | None


def iceberg_state(root: Path, *, snapshot_id: int | None = None, as_of_ms: int | None = None) -> IcebergState:
    """The data files of one Iceberg snapshot: the current one, a given id, or the one current
    at `as_of_ms`. Seals are read as of the same moment as events."""
    from ..export.iceberg import (
        WATERMARK_PROP,
        local_path,
        open_tables,
        paired_seals_snapshot,
        resolve_snapshot,
    )

    events, seals = open_tables(root, create=False)
    if events is None:
        raise FileNotFoundError(f"no Iceberg tables under {root}")
    snap = resolve_snapshot(events, snapshot_id=snapshot_id, as_of_ms=as_of_ms)
    at_ms = snap.timestamp_ms if snap else None
    seal_snap = paired_seals_snapshot(events, seals, snap)

    def files(table, s) -> list[str]:
        if s is None:
            return []
        tasks = list(table.scan(snapshot_id=s.snapshot_id).plan_files())
        if any(task.delete_files for task in tasks):
            raise ValueError(
                f"{table.name()} snapshot {s.snapshot_id} has delete files; this reader needs none"
            )
        return [local_path(task.file.file_path) for task in tasks]

    wm = None
    for s in [x for x in events.snapshots() if at_ms is None or x.timestamp_ms <= at_ms]:
        v = (s.summary.additional_properties if s.summary else {}).get(WATERMARK_PROP)
        wm = int(v) if v else wm
    return IcebergState(
        events_snapshot=snap.snapshot_id if snap else None,
        seals_snapshot=seal_snap.snapshot_id if seal_snap else None,
        events_files=files(events, snap),
        seals_files=files(seals, seal_snap),
        watermark_us=wm,
    )


def views_sql(
    root: Path, source: str = "parquet", *, snapshot_id: int | None = None, as_of_ms: int | None = None
) -> str:
    """The SQL that sets up a session over one source. Only datasets with files get views (an
    empty file list is an error in DuckDB). Parquet views name the manifest's files, so the
    SQL is regenerated after every export (the exporter and `analyze` both do)."""
    root = Path(root)
    parts = [
        "-- mailroom-archive analysis views; generated by `mailroom-archive analyze`, do not edit.",
        "SET TimeZone = 'UTC';",
    ]
    if source == "parquet":
        found = manifest_parts(root)
        events, seals = found.get("events", []), found.get("seals", [])
        has_events, has_seals = bool(events), bool(seals)
        parts += [
            "-- Point at another copy (for example an S3 prefix with httpfs) by changing archive_root.",
            f"SET VARIABLE archive_root = {_root_literal(str(root.resolve()))};",
        ]
        if has_events:
            parts += [_events_parquet(events), TYPED_VIEWS]
        if has_seals:
            parts.append(_seals_parquet(seals))
    elif source == "iceberg":
        st = iceberg_state(root, snapshot_id=snapshot_id, as_of_ms=as_of_ms)
        has_events, has_seals = bool(st.events_files), bool(st.seals_files)
        parts.append(
            f"-- Iceberg events snapshot {st.events_snapshot}, seals snapshot {st.seals_snapshot}, "
            f"export watermark {st.watermark_us}"
        )
        if has_events:
            parts += [_events_iceberg(st.events_files), TYPED_VIEWS]
        if has_seals:
            parts.append(_seals_iceberg(st.seals_files))
    else:
        raise ValueError(f"source must be one of {', '.join(SOURCES)}")
    if has_events and has_seals:
        parts.append(COVERAGE_VIEW)
    return "\n".join(p for p in parts if p) + "\n"


def write_views(root: Path, source: str = "parquet", **snapshot) -> Path:
    """Write the session SQL beside the data: views.sql (Parquet; portable, from the manifest) or
    views-iceberg.sql (pinned to one snapshot's files)."""
    import os
    import uuid

    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    path = root / ("views.sql" if source == "parquet" else "views-iceberg.sql")
    tmp = root / f".{path.name}.{uuid.uuid4().hex}.tmp"
    tmp.write_text(views_sql(root, source, **snapshot))
    os.replace(tmp, path)
    return path


def connect(root: Path, source: str = "parquet", **snapshot):
    """An in-memory DuckDB connection with the views installed."""
    import duckdb

    con = duckdb.connect()
    con.execute(views_sql(root, source, **snapshot))
    return con
