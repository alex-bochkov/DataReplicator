-- Distributor database, independent of every destination database.
-- Apply to the PostgreSQL database configured as the distributor endpoint.
CREATE SCHEMA IF NOT EXISTS data_replicator_distributor;

CREATE TABLE IF NOT EXISTS data_replicator_distributor.streams (
    stream_id uuid PRIMARY KEY,
    source_identity text NOT NULL,
    source_database text NOT NULL,
    capture_signature text NOT NULL,
    captured_lsn bytea,
    captured_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (captured_lsn IS NULL OR octet_length(captured_lsn) = 10)
);

CREATE TABLE IF NOT EXISTS data_replicator_distributor.transactions (
    stream_id uuid NOT NULL REFERENCES data_replicator_distributor.streams(stream_id),
    commit_lsn bytea NOT NULL CHECK (octet_length(commit_lsn) = 10),
    source_commit_time timestamptz,
    payload jsonb NOT NULL,
    payload_sha256 bytea NOT NULL CHECK (octet_length(payload_sha256) = 32),
    captured_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stream_id, commit_lsn)
);

CREATE TABLE IF NOT EXISTS data_replicator_distributor.consumers (
    stream_id uuid NOT NULL REFERENCES data_replicator_distributor.streams(stream_id),
    consumer_id uuid NOT NULL,
    applied_lsn bytea CHECK (applied_lsn IS NULL OR octet_length(applied_lsn) = 10),
    applied_at timestamptz,
    enabled boolean NOT NULL DEFAULT true,
    PRIMARY KEY (stream_id, consumer_id)
);

CREATE INDEX IF NOT EXISTS ix_distributor_transactions_captured_at
    ON data_replicator_distributor.transactions(stream_id, captured_at);

-- Capture protocol: within one distributor transaction, insert every complete
-- source commit and update streams.captured_lsn to the highest durable commit.
-- Never advance captured_lsn ahead of an inserted transaction.
-- Apply protocol: consumer checkpoints are hints only; authoritative applied
-- checkpoints remain atomic with target data in each destination database.
-- Retention must honor every enabled consumer's acknowledged checkpoint.

-- Additions to the original draft. Never assume existing payloads can be decoded.
-- A legacy stream with no verified schema requires a fresh snapshot.
ALTER TABLE data_replicator_distributor.streams
    ADD COLUMN IF NOT EXISTS source_schema jsonb,
    ADD COLUMN IF NOT EXISTS floor_lsn bytea,
    ADD COLUMN IF NOT EXISTS source_time timestamp,
    ADD COLUMN IF NOT EXISTS retained_bytes bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS captured_sequence bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS capture_node text;
ALTER TABLE data_replicator_distributor.transactions
    ADD COLUMN IF NOT EXISTS previous_lsn bytea,
    ADD COLUMN IF NOT EXISTS payload_binary bytea,
    ADD COLUMN IF NOT EXISTS sequence_number bigint,
    ADD COLUMN IF NOT EXISTS payload_bytes integer;
ALTER TABLE data_replicator_distributor.consumers
    ADD COLUMN IF NOT EXISTS snapshot_lsn bytea,
    ADD COLUMN IF NOT EXISTS apply_node text;
CREATE UNIQUE INDEX IF NOT EXISTS ix_distributor_sequence
    ON data_replicator_distributor.transactions(stream_id, sequence_number);
CREATE TABLE IF NOT EXISTS data_replicator_distributor.schema_version (
    version integer PRIMARY KEY
);
INSERT INTO data_replicator_distributor.schema_version(version) VALUES (1) ON CONFLICT DO NOTHING;

-- A marker describes an observed overlap, never the authority for delivery.
-- This table contains no source row values. A recorded boundary can precede
-- target commit. Only the destination's committed state can confirm publication.
CREATE TABLE IF NOT EXISTS data_replicator_distributor.markers (
    marker_id uuid PRIMARY KEY,
    stream_id uuid NOT NULL,
    consumer_id uuid NOT NULL,
    kind text NOT NULL CHECK (kind IN ('snapshot', 'validation')),
    lower_lsn bytea NOT NULL CHECK (octet_length(lower_lsn) = 10),
    upper_lsn bytea NOT NULL CHECK (octet_length(upper_lsn) = 10 AND upper_lsn > lower_lsn),
    source_anchor timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (stream_id, consumer_id)
        REFERENCES data_replicator_distributor.consumers(stream_id, consumer_id)
);
CREATE INDEX IF NOT EXISTS ix_markers_consumer
    ON data_replicator_distributor.markers(stream_id,consumer_id,recorded_at DESC);

CREATE TABLE IF NOT EXISTS data_replicator_distributor.schema_reviews (
    stream_id uuid NOT NULL REFERENCES data_replicator_distributor.streams(stream_id),
    after_lsn bytea NOT NULL CHECK (octet_length(after_lsn)=10),
    fingerprint text NOT NULL,
    ddl_lsn bytea CHECK (octet_length(ddl_lsn)=10),
    details jsonb NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(stream_id,after_lsn,fingerprint)
);
INSERT INTO data_replicator_distributor.schema_version(version) VALUES (2) ON CONFLICT DO NOTHING;

-- One v2 manifest per large commit. Its chunks, digest, sequence and stream
-- checkpoint belong to the same transaction. Write the manifest last after
-- hashing each ordered chunk. Normal v1 payloads remain inline and unchanged.
CREATE TABLE IF NOT EXISTS data_replicator_distributor.transaction_chunks (
    stream_id uuid NOT NULL,
    commit_lsn bytea NOT NULL,
    chunk_index integer NOT NULL CHECK (chunk_index BETWEEN 0 AND 1023),
    chunk_data bytea NOT NULL CHECK (octet_length(chunk_data) BETWEEN 1 AND 1048576),
    PRIMARY KEY (stream_id, commit_lsn, chunk_index),
    FOREIGN KEY (stream_id, commit_lsn)
        REFERENCES data_replicator_distributor.transactions(stream_id, commit_lsn)
        ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
);
INSERT INTO data_replicator_distributor.schema_version(version) VALUES (3) ON CONFLICT DO NOTHING;
