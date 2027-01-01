CREATE TABLE account (
    id             UUID PRIMARY KEY,
    owner_name     VARCHAR(255) NOT NULL,
    balance_cents  BIGINT NOT NULL DEFAULT 0,
    created_at     TIMESTAMP NOT NULL,
    updated_at     TIMESTAMP NOT NULL
);

-- account_transaction.id is the business transaction id (business_tx_id) carried by the outbox
-- event's headers, the Kafka record and the consumer's received_event row (finding T4).
CREATE TABLE account_transaction (
    id                       UUID PRIMARY KEY,
    account_id               UUID NOT NULL REFERENCES account (id),
    type                     VARCHAR(20) NOT NULL,
    amount_cents             BIGINT NOT NULL,
    resulting_balance_cents  BIGINT NOT NULL,
    created_at               TIMESTAMP NOT NULL
);

CREATE INDEX idx_account_transaction_account_id ON account_transaction (account_id, created_at);
