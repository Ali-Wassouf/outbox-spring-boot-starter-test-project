-- One row per delivery the consumer saw, duplicates included (finding T6: with a unique
-- constraint on outbox_event_id, duplicates were invisible and the old "no double-processing"
-- check could never fail). arrival_seq is the true arrival order.
--
-- The message contract (business_tx_id, account_id, account_seq) comes from the payload, so any
-- outbox library can feed this table. outbox_event_id and aggregate_version are the library's own
-- headers when it sends them (outbox-spring-boot-starter does), null otherwise.
CREATE TABLE received_event (
    arrival_seq              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    outbox_event_id          UUID,
    business_tx_id           UUID,
    account_id               UUID NOT NULL,
    account_seq              BIGINT NOT NULL,
    aggregate_version        BIGINT,
    sequence_number          BIGINT,
    type                     VARCHAR(20) NOT NULL,
    amount_cents             BIGINT NOT NULL,
    resulting_balance_cents  BIGINT NOT NULL,
    occurred_at              TIMESTAMP NOT NULL,
    kafka_ts                 TIMESTAMP,
    received_at              TIMESTAMP NOT NULL,
    -- on account_seq: APPLIED (== last + 1), DUPLICATE (<= last), GAP (> last + 1: the events in
    -- between must have ended FAILED in the outbox)
    outcome                  VARCHAR(10) NOT NULL,
    kafka_partition          INT,
    kafka_offset             BIGINT,
    consumer_thread          TEXT
);

CREATE INDEX idx_received_event_account_arrival ON received_event (account_id, arrival_seq);
CREATE INDEX idx_received_event_btx ON received_event (business_tx_id);

-- The consumer's per-account ordering state, on account_seq.
CREATE TABLE account_state (
    account_id    UUID PRIMARY KEY,
    last_seq      BIGINT NOT NULL,
    applied       BIGINT NOT NULL,
    duplicates    BIGINT NOT NULL,
    gaps          BIGINT NOT NULL,
    gap_versions  BIGINT NOT NULL
);
