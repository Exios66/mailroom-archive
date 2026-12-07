-- Dojo runs: sealed mailroom_record runs the dojo run follower verified and copied in.
-- Self-contained, so it can become a numbered migration as is. The follower is off unless
-- MAILROOM_ARCHIVE_DOJO_RUNS_ENABLED is true; with it off these tables stay empty.

-- One row per run the follower has seen: its header, the seal it imported, and its state.
CREATE TABLE IF NOT EXISTS {ks}.dojo_runs (
    run_id            text PRIMARY KEY,
    status            text,                      -- waiting | refused | pruned | importing | imported | mismatch
    detail            text,                      -- why, in tokens and counts; never document content
    problems          map<text, int>,            -- failing verify or readback problem kind -> count
    kind              text,
    origin            text,
    backend           text,
    policy_hash       text,
    prompt_set        text,
    code_version      text,
    created_at        text,                      -- the header's UTC ISO string, as stored
    header            blob,                      -- canonical JSON of the run header
    seal_n            bigint,                    -- the seal the imported rows are bounded by
    seal_hash         blob,
    seal_event_count  bigint,
    seal_documents    int,
    seal              blob,                      -- canonical JSON of that seal, so the archive can re-check it
    claim             uuid,                      -- the import in progress; its later writes need it
    checked_at        timestamp,
    imported_at       timestamp
);

-- Q: which documents does a run hold, and where does each chain end.
CREATE TABLE IF NOT EXISTS {ks}.dojo_run_docs (
    run_id      text,
    doc_id      text,                            -- the document's content SHA-256, or _run
    head_seq    bigint,
    head_hash   blob,
    events      bigint,
    PRIMARY KEY ((run_id), doc_id)
);

-- Q: one document's chain in one run, in seq order. stored is the line exactly as the
-- record hashed it, so the chain re-verifies from the archive alone.
CREATE TABLE IF NOT EXISTS {ks}.dojo_run_events_by_doc (
    run_id          text,
    doc_id          text,
    seq             bigint,
    ts              text,
    kind            text,
    node            text,
    agent           text,
    attempt         bigint,
    model           text,
    prompt_id       text,
    tokens_in       bigint,
    tokens_out      bigint,
    tokens_cached   bigint,
    latency_ms      double,
    cause           text,
    schema_version  int,
    prev_hash       blob,
    event_hash      blob,
    stored          blob,
    PRIMARY KEY ((run_id, doc_id), seq)
) WITH CLUSTERING ORDER BY (seq ASC)
  AND compression = {'class': 'ZstdCompressor', 'compression_level': 3};
