-- Copy of outbox-core's DDL (space/aliwassouf/outbox/ddl/postgresql/outbox_aggregate_sequence.sql).
CREATE TABLE outbox_aggregate_sequence (
    aggregate_type  VARCHAR(255) NOT NULL,
    aggregate_id    VARCHAR(255) NOT NULL,
    last_version    BIGINT NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
);
