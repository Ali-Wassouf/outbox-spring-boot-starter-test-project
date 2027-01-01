-- H1 (performance suite only): a complete audit trail of outbox_event, written by the database
-- itself. Only applied when PERF_AUDIT=true (perf.audit), which adds classpath:db/migration/perf to
-- the Flyway locations (PerfAuditConfiguration); OutboxDdlDriftTest only reads db/migration/ledger.
--
-- Every row carries one clock, the database's (db_time = clock_timestamp()), so the audit-based
-- invariants (C12, C15, C19, C21) are immune to the replica clock skew they test. Deleted rows are
-- kept, so cleanup can't destroy dead-letter evidence. Cost: one insert per state change.
CREATE TABLE outbox_event_audit (
    audit_id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id               UUID NOT NULL,
    op                     CHAR(1) NOT NULL,          -- I / U / D
    old_status             VARCHAR(20),
    new_status             VARCHAR(20),
    attempts               INT,
    locked_by              VARCHAR(255),
    processing_started_at  TIMESTAMP,
    next_retry_at          TIMESTAMP,
    aggregate_type         VARCHAR(255),
    aggregate_id           VARCHAR(255),
    aggregate_version      BIGINT,
    db_time                TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    txid                   BIGINT NOT NULL DEFAULT txid_current()
);

CREATE INDEX idx_outbox_event_audit_event ON outbox_event_audit (event_id, audit_id);

CREATE FUNCTION outbox_event_audit_fn() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO outbox_event_audit (event_id, op, old_status, new_status, attempts, locked_by,
                processing_started_at, next_retry_at, aggregate_type, aggregate_id, aggregate_version)
        VALUES (NEW.id, 'I', NULL, NEW.status, NEW.attempts, NEW.locked_by, NEW.processing_started_at,
                NEW.next_retry_at, NEW.aggregate_type, NEW.aggregate_id, NEW.aggregate_version);
        RETURN NEW;
    ELSIF TG_OP = 'UPDATE' THEN
        INSERT INTO outbox_event_audit (event_id, op, old_status, new_status, attempts, locked_by,
                processing_started_at, next_retry_at, aggregate_type, aggregate_id, aggregate_version)
        VALUES (NEW.id, 'U', OLD.status, NEW.status, NEW.attempts, NEW.locked_by, NEW.processing_started_at,
                NEW.next_retry_at, NEW.aggregate_type, NEW.aggregate_id, NEW.aggregate_version);
        RETURN NEW;
    ELSE
        INSERT INTO outbox_event_audit (event_id, op, old_status, new_status, attempts, locked_by,
                processing_started_at, next_retry_at, aggregate_type, aggregate_id, aggregate_version)
        VALUES (OLD.id, 'D', OLD.status, NULL, OLD.attempts, OLD.locked_by, OLD.processing_started_at,
                OLD.next_retry_at, OLD.aggregate_type, OLD.aggregate_id, OLD.aggregate_version);
        RETURN OLD;
    END IF;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER outbox_event_audit_trg
    -- Only updates that set a status or claim column: the head marker's own updates (is_head only)
    -- are not state changes of the event, and would read as PENDING -> PENDING transitions.
    AFTER INSERT OR DELETE OR UPDATE OF status, attempts, locked_by, processing_started_at, next_retry_at
    ON outbox_event
    FOR EACH ROW EXECUTE FUNCTION outbox_event_audit_fn();
