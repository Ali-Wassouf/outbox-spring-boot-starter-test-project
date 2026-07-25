# ledger-consumer

The subscriber side of the [outbox ledger demo](../README.md) — a plain Kafka consumer verifying
`ledger-service`'s delivery guarantees. Deliberately has **no dependency on
`outbox-spring-boot-starter`** at all: it only knows the wire format published to Kafka, matching a
real cross-service contract where the consumer doesn't share Java types with the producer (see its
own copy of the message shape,
[`AccountTransactionRecordedMessage`](src/main/java/space/aliwassouf/ledgerdemo/consumer/AccountTransactionRecordedMessage.java)).

Runs as a single replica (unlike `ledger-service`'s 10).

## What it does

[`AccountEventListener`](src/main/java/space/aliwassouf/ledgerdemo/consumer/AccountEventListener.java)
(`@KafkaListener` on topic `account-events`) does two things per message:

1. **Dedupe**: inserts into `received_event` keyed by the unique `outbox_event_id` header. Relies on
   catching the database's unique-constraint violation on insert (not a pre-check `SELECT`, which
   would have a race). A rejected duplicate is expected occasionally — Kafka's own at-least-once
   redelivery — and is logged, not treated as an error.
2. **Ordering tracking**: records each message's `sequence_number` header. `received_event` also
   has a separate DB-generated `arrival_seq` column tracking true arrival order, independent of
   `sequence_number` itself (the value actually being checked for violations).

## REST API

| Method | Path | Description |
|---|---|---|
| `GET` | `/verification/summary` | Total received, distinct accounts, and — per account — whether `sequence_number`s arrived strictly increasing. Demonstrates the library's documented ordering trade-off directly: **expected to sometimes show out-of-order accounts**, not a bug. See the library's own README, "Ordering". |

## Configuration

Same env-override pattern as `ledger-service` (`DB_HOST`/`DB_PORT`/`KAFKA_BOOTSTRAP_SERVERS`, etc.)
— `DB_NAME` defaults to `ledger_consumer`. Port `8081`.

## Running standalone

```bash
mvn clean package -DskipTests
DB_HOST=localhost DB_PORT=5432 java -jar target/ledger-consumer-0.1.0-SNAPSHOT.jar
```

Requires a reachable Postgres/Kafka with `ledger-service` (or something else) actually publishing to
the `account-events` topic for there to be anything to consume — see the
[parent README](../README.md).
