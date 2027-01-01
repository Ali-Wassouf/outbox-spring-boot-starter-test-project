-- Copy of outbox-core's DDL (space/aliwassouf/outbox/ddl/postgresql/relay_instance.sql).
CREATE TABLE relay_instance (
    instance_id       VARCHAR(255) PRIMARY KEY,
    last_heartbeat_at TIMESTAMP NOT NULL
);
