-- Runs once against the default POSTGRES_DB ("ledger", created by the postgres image itself from
-- the POSTGRES_DB env var) to also create the second database ledger-consumer needs (M3).
CREATE DATABASE ledger_consumer;