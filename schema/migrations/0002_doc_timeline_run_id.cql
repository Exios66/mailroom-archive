-- Example of a real alter: which pipeline run produced each timeline event.
-- Nullable and per event (not STATIC), so existing rows read as null and no backfill is needed.
-- Nothing writes it yet; the run-aware ingest work populates it.
ALTER TABLE {ks}.doc_timeline ADD IF NOT EXISTS run_id text;
