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

1. **Records every delivery**, duplicates included, in `received_event` (`arrival_seq` is the true
   arrival order), so perf-runner can count duplicates.
2. **Orders on the message contract**: `transactionId` (business_tx_id), `accountId` and `accountSeq`
   come from the payload, so any outbox library can feed it. Per account, `accountSeq == last + 1`
   is APPLIED, `<= last` DUPLICATE, `> last + 1` GAP (`account_state`). The library's
   `outbox_event_id` and `aggregate_version` headers are stored when it sends them, and are
   optional.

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
