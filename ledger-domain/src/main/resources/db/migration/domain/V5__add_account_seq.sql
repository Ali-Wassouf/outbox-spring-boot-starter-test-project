-- The message contract's account_seq: each account's gapless event sequence, assigned by the
-- application under the account's row lock in the business transaction, so the consumer and the
-- runner can judge order without any outbox library's own version column.
ALTER TABLE account ADD COLUMN event_seq BIGINT NOT NULL DEFAULT 0;
ALTER TABLE account_transaction ADD COLUMN account_seq BIGINT;

CREATE INDEX idx_account_transaction_account_seq ON account_transaction (account_id, account_seq);
