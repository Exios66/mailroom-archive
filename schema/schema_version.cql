-- Bootstrap, not a migration: the bookkeeping the migration runner needs before it can run one.
-- One row per applied migration; checksum is the sha256 of the migration's source files.
CREATE TABLE IF NOT EXISTS {ks}.schema_version (
    version     int PRIMARY KEY,
    name        text,
    checksum    text,
    applied_at  timestamp,
    applied_by  text                              -- host:pid of the runner
);

-- One row while a runner works (lightweight transaction, expires after the TTL if it dies).
CREATE TABLE IF NOT EXISTS {ks}.schema_lock (
    name        text PRIMARY KEY,
    owner       text,
    acquired_at timestamp
);
