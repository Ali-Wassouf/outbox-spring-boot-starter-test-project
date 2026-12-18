-- One row per delivery the consumer saw, duplicates included (finding T6: with a unique
-- constraint on outbox_event_id, duplicates were invisible and the old "no double-processing"
-- check could never fail). arrival_seq is the true arrival order.
CREATE TABLE received_event (
    arrival_seq              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    outbox_event_id          UUID NOT NULL,
    business_tx_id           UUID,
    account_id               UUID NOT NULL,
    aggregate_version        BIGINT NOT NULL,
    sequence_number          BIGINT,
    type                     VARCHAR(20) NOT NULL,
    amount_cents             BIGINT NOT NULL,
    resulting_balance_cents  BIGINT NOT NULL,
    occurred_at              TIMESTAMP NOT NULL,
    kafka_ts                 TIMESTAMP,
    received_at              TIMESTAMP NOT NULL,
    -- APPLIED (version == last + 1), DUPLICATE (version <= last), GAP (version > last + 1: the
    -- versions in between must have ended FAILED in the outbox)
    outcome                  VARCHAR(10) NOT NULL,
    kafka_partition          INT,
    kafka_offset             BIGINT,
    consumer_thread          TEXT
);

CREATE INDEX idx_received_event_account_arrival ON received_event (account_id, arrival_seq);
CREATE INDEX idx_received_event_btx ON received_event (business_tx_id);

-- The consumer's per-account ordering state (library README rule on aggregate_version).
CREATE TABLE account_state (
    account_id    UUID PRIMARY KEY,
    last_version  BIGINT NOT NULL,
    applied       BIGINT NOT NULL,
    duplicates    BIGINT NOT NULL,
    gaps          BIGINT NOT NULL,
    gap_versions  BIGINT NOT NULL
);
