-- Dojo run lookups: which imported runs touched a document, and which runs were made on a day.
-- Additive: two new tables. The follower writes them after a run's readback passes; every
-- value in them is fixed for a run (its header), so a late or repeated write never changes a
-- row. Status and seal stay in dojo_runs: join on run_id. Keyspaces that imported runs before
-- this migration fill them with `mailroom-archive dojo reindex`.

-- Runs by document. content_sha256 is the record's doc_id (the document's content SHA-256)
-- as bytes, the same key as blobs and sightings_by_sha. The record's run-level chain
-- ("_run") is not a document and gets no row.
CREATE TABLE IF NOT EXISTS {ks}.dojo_runs_by_doc (
    content_sha256  blob,
    created         timestamp,                   -- the run header's created_at, to the millisecond
    run_id          text,
    created_at      text,                        -- the header's value as written
    kind            text,
    origin          text,
    PRIMARY KEY ((content_sha256), created, run_id)
) WITH CLUSTERING ORDER BY (created DESC, run_id ASC);

-- Runs by the UTC day of the header's created_at, newest first within each kind.
-- WHERE day = ? lists a day; WHERE day = ? AND kind = ? narrows it to one kind.
CREATE TABLE IF NOT EXISTS {ks}.dojo_runs_by_day (
    day             date,
    kind            text,
    created         timestamp,
    run_id          text,
    created_at      text,
    origin          text,
    backend         text,
    policy_hash     text,
    prompt_set      text,
    code_version    text,
    PRIMARY KEY ((day), kind, created, run_id)
) WITH CLUSTERING ORDER BY (kind ASC, created DESC, run_id ASC);
