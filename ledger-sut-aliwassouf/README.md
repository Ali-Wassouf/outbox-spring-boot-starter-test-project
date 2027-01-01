# ledger-sut-aliwassouf

The system under test for `outbox-spring-boot-starter`: the publisher side of the
[outbox ledger demo](../README.md), run as the compose service `ledger-service`. The ledger itself
(accounts, the REST API, the business transaction, `account_seq`) is in
[`ledger-domain`](../ledger-domain), shared by every library's module; this module adds the
library: [`StarterOutboxPort`](src/main/java/space/aliwassouf/ledgerdemo/service/outbox/StarterOutboxPort.java)
(the one `OutboxPort` the domain calls inside the business transaction), the Kafka event handler,
the outbox DDL, the relay settings and the perf endpoints. Every mutation publishes an outbox
event, in the same transaction as the business write, which the library relays to Kafka.

Runs as 10 replicas behind nginx in the full demo (see the [parent README](../README.md)) to
exercise the library's partitioned horizontal-scaling relay — but works standalone against a single
Postgres/Kafka too.

## Domain model

- **`Account`**: `id`, `ownerName`, `balanceCents`, `createdAt`, `updatedAt`.
- **`AccountTransaction`**: an immutable ledger entry per mutation — `accountId`, `accountSeq`, `type`
  (`DEPOSIT`/`WITHDRAW`/`TRANSFER_IN`/`TRANSFER_OUT`), `amountCents`, `resultingBalanceCents`,
  `createdAt`.

Both live in `ledger-domain`. `accountSeq` is the message contract's per-account sequence
(`account.event_seq + 1`, under the account's row lock), carried in the payload next to
`transactionId` (business_tx_id) and `accountId`, so the consumer and perf-runner judge order on it,
not on the library's `aggregate_version`.

`AccountService` locks the account row (`PESSIMISTIC_WRITE`) before mutating it — a correctness
concern distinct from the outbox's own row locking. `transfer` locks both accounts in a fixed order
(by UUID comparison) regardless of transfer direction, so two concurrent transfers between the same
pair of accounts can never deadlock. A failed `withdraw` (insufficient funds) throws before any
write happens, so the balance change and the outbox insert roll back together, atomically — a live
demonstration of the library's "publish joins the caller's transaction" guarantee.

## REST API

| Method | Path | Description |
|---|---|---|
| `POST` | `/accounts` | Create an account. Body: `{"ownerName": "..."}` |
| `GET` | `/accounts/{id}` | Get an account |
| `POST` | `/accounts/{id}/deposit` | Body: `{"amountCents": N}` |
| `POST` | `/accounts/{id}/withdraw` | Body: `{"amountCents": N}`. 409 if insufficient funds |
| `POST` | `/accounts/transfer` | Body: `{"fromAccountId", "toAccountId", "amountCents"}` |
| `GET` | `/debug/partition` | This instance's live outbox partition range (only registered when `outbox.relay.partitioning.enabled=true`) — see [`PartitionDebugController`](src/main/java/space/aliwassouf/ledgerdemo/service/debug/PartitionDebugController.java) |

Plus whatever `outbox-spring-boot-starter` itself exposes, notably `/actuator/health/outbox`.

## Outbox integration

[`KafkaAccountEventHandler`](src/main/java/space/aliwassouf/ledgerdemo/service/outbox/KafkaAccountEventHandler.java)
implements the library's `EventHandler<AccountTransactionRecordedPayload>`: publishes to Kafka topic
`account-events`, keyed by `accountId` (so Kafka's own partitioning preserves per-account order),
with `outbox_event_id` (consumer-side dedupe key) and `sequence_number` (ordering) as headers.
Serializes the payload itself with the app's own Jackson 3 `ObjectMapper` rather than Spring Kafka's
`JsonSerializer`, which is still hard-compiled against Jackson 2 regardless of Spring Boot version —
see [`../lib-feedback.md`](../lib-feedback.md).

Schema: `ledger-service` owns the outbox DDL directly
([`db/migration/ledger/`](src/main/resources/db/migration/ledger)), copied from the library's
reference DDL, rather than pointing Flyway at anything library-provided — the library itself never
creates or manages its own schema (see the library's own README).

## Configuration

Key `application.yml` settings (env-overridable — see the file for the full list):

- `outbox.relay.partitioning.enabled` — off by default in a bare run; the full demo turns this on
  to exercise horizontal scaling.
- `DB_HOST`/`DB_PORT`/`DB_NAME`/`DB_USERNAME`/`DB_PASSWORD`, `KAFKA_BOOTSTRAP_SERVERS` — all default
  to `localhost`/standard ports for running directly with `java -jar`; Docker Compose overrides them
  to the service names (`postgres`, `kafka:29092`).
- `spring.datasource.hikari.maximum-pool-size: 5` — deliberately small; at 10 replicas the default
  of 10 alone saturates Postgres's default `max_connections`.

## Running standalone

```bash
# from the project root: the module is only in the reactor with its profile
mvn -P sut-aliwassouf-starter -pl ledger-sut-aliwassouf -am clean package -DskipTests
DB_HOST=localhost DB_PORT=5432 java -jar ledger-sut-aliwassouf/target/app.jar
```

`outbox-spring-boot-starter` resolves straight from Maven Central — just needs a reachable
Postgres/Kafka, see the [parent README](../README.md) for bringing those up via Docker Compose.
