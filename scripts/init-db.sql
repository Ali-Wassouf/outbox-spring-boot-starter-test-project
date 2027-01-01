-- Runs once against the default POSTGRES_DB ("ledger") to create the consumer's database and the
-- statistics extension perf-runner reads (top statements, finding T16).
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE DATABASE ledger_consumer;
\c ledger_consumer
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
