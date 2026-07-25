CREATE TABLE received_event (
    id                       UUID PRIMARY KEY,
    -- Separate from sequence_number (the value we're checking for ordering violations) -
    -- this is a DB-assigned monotonic record of actual arrival order at this consumer.
    arrival_seq              BIGINT GENERATED ALWAYS AS IDENTITY,
    outbox_event_id          UUID NOT NULL,
    account_id               UUID NOT NULL,
    type                     VARCHAR(20) NOT NULL,
    amount_cents             BIGINT NOT NULL,
    resulting_balance_cents  BIGINT NOT NULL,
    sequence_number          BIGINT NOT NULL,
    occurred_at              TIMESTAMP NOT NULL,
    received_at              TIMESTAMP NOT NULL,
    CONSTRAINT uq_received_event_outbox_event_id UNIQUE (outbox_event_id)
);

CREATE INDEX idx_received_event_account_arrival ON received_event (account_id, arrival_seq);
