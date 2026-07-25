-- Copied from outbox-core's own db/migration/outbox/postgresql/V2__create_relay_instance.sql
-- (space.aliwassouf:outbox-core:0.1.0-SNAPSHOT). See V1__create_outbox_event.sql in this directory
-- and lib-feedback.md for why this is owned here rather than referenced as a separate Flyway
-- location pointed at the library's jar.
CREATE TABLE relay_instance (
    instance_id       VARCHAR(255) PRIMARY KEY,
    last_heartbeat_at TIMESTAMP NOT NULL
);