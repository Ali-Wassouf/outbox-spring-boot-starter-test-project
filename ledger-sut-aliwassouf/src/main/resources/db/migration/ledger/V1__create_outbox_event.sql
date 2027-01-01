-- Copy of outbox-core's DDL (space/aliwassouf/outbox/ddl/postgresql/outbox_event.sql), owned here
-- because the library never runs migrations itself. OutboxDdlDriftTest compares this file with the
-- DDL inside the installed outbox-core jar, so the two can't drift apart again (finding T1).
CREATE TABLE outbox_event (
    id                     UUID PRIMARY KEY,
    sequence_number        BIGINT GENERATED ALWAYS AS IDENTITY,
    aggregate_type         VARCHAR(255) NOT NULL,
    aggregate_id           VARCHAR(255) NOT NULL,
    aggregate_version      BIGINT NOT NULL,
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
    is_head                BOOLEAN NOT NULL DEFAULT FALSE,
    partition_key          INT NOT NULL
);

-- Supports the claim query: PENDING rows in claim order (created_at, id), so the
-- unordered claim reads only as many rows as it locks, and the claim's due check
-- (next_retry_at IS NULL OR next_retry_at <= now) is a filter on that ordered scan.
CREATE INDEX idx_outbox_event_pending ON outbox_event (created_at, id) WHERE status = 'PENDING';

-- Supports the ordered claim (ordering=PER_AGGREGATE): each aggregate's head, its lowest
-- unfinished aggregate_version, is the first entry of the aggregate in this index, so the
-- claim reads heads only instead of checking every queued version against its predecessors.
CREATE INDEX idx_outbox_event_unfinished ON outbox_event (aggregate_type, aggregate_id, aggregate_version)
    WHERE status IN ('PENDING', 'PROCESSING');

-- Head of each aggregate (lowest unfinished version), kept by the relay and the publisher. The
-- ordered claim with outbox.relay.claim-strategy=head-marker reads this index only.
CREATE INDEX idx_outbox_event_head ON outbox_event (created_at, id) WHERE status = 'PENDING' AND is_head;

-- Supports the cleanup query: WHERE status = ? AND updated_at < ?
CREATE INDEX idx_outbox_event_cleanup ON outbox_event (status, updated_at);

-- One row per version of an aggregate; also serves the relay's per-aggregate ordering check
-- ("is there an unfinished lower version of this aggregate?").
CREATE UNIQUE INDEX uq_outbox_event_aggregate_version ON outbox_event (aggregate_type, aggregate_id, aggregate_version);
