-- Copied from outbox-core's own db/migration/outbox/postgresql/V1__create_outbox_event.sql
-- (space.aliwassouf:outbox-core:0.1.0-SNAPSHOT). Owned here directly instead of pointing Flyway at
-- the library's bundled classpath location - see lib-feedback.md for why: the library's own
-- locations mix dialect-specific (H2 vs PostgreSQL) migrations under one classpath root, and its
-- migration version numbers aren't scoped to avoid colliding with a consumer's own. Copying the
-- DDL here (a path the library documents and explicitly supports, see OutboxSchemaMissingException
-- and README.md's "Neither" row) sidesteps both problems entirely.
CREATE TABLE outbox_event (
    id                     UUID PRIMARY KEY,
    sequence_number        BIGINT GENERATED ALWAYS AS IDENTITY,
    aggregate_type         VARCHAR(255) NOT NULL,
    aggregate_id           VARCHAR(255) NOT NULL,
    event_type             VARCHAR(255) NOT NULL,
    payload                TEXT NOT NULL,
    headers                TEXT,
    status                 VARCHAR(20) NOT NULL,
    attempts               INT NOT NULL DEFAULT 0,
    occurred_at            TIMESTAMP NOT NULL,
    created_at             TIMESTAMP NOT NULL,
    updated_at             TIMESTAMP NOT NULL,
    next_retry_at          TIMESTAMP,
    locked_by              VARCHAR(255),
    processing_started_at  TIMESTAMP,
    partition_key          INT NOT NULL
);

-- Supports the claim query: WHERE status = 'PENDING' [AND next_retry_at ...] ORDER BY created_at, id
CREATE INDEX idx_outbox_event_claim ON outbox_event (status, next_retry_at, created_at, id);

-- Supports consumer-side gap detection/reordering per aggregate_id (see requirements.md 4.2).
CREATE INDEX idx_outbox_event_aggregate ON outbox_event (aggregate_id, sequence_number);