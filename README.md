# Outbox Ledger Demo

A multi-instance financial-ledger system used to validate
[`outbox-spring-boot-starter`](https://github.com/Ali-Wassouf/outbox-spring-boot-starter) under
real conditions — 10 concurrent service instances writing to a shared Postgres database, publishing
through the transactional outbox pattern to Kafka, consumed by a separate service. This isn't a
ledger app in its own right; it exists to exercise the library's horizontal-scaling partitioning,
delivery guarantees, ordering trade-offs, and crash recovery under real Dockerized load — not just
the library's own unit/integration tests exercising it in isolation.


## Architecture

```
                        ┌──────────┐
   curl ──────────────► │  nginx   │  :8080
                        └────┬─────┘
                             │ round-robins across replicas
                 ┌───────────┼───────────┐
                 ▼           ▼           ▼
           ledger-service  ledger-service  ...  (x10, scaled)
                 │           │           │
                 └─────┬─────┴─────┬─────┘
                        ▼           │ publish (Kafka, keyed by accountId)
                   Postgres         ▼
                 (ledger DB)      Kafka
                                    │
                                    ▼
                             ledger-consumer  :8081
                                    │
                                    ▼
                             Postgres (ledger_consumer DB)
```

- **`ledger-service`** — the system under test: `ledger-domain` (REST API for account operations,
  the business transaction) plus one outbox library's module, `ledger-sut-<library>`
  (`ledger-sut-aliwassouf` by default). Publishes an outbox event per mutation inside the same
  transaction as the business write, relayed to Kafka by the library. Scaled to 10 replicas behind
  nginx to exercise the library's partitioned horizontal-scaling relay.
- **`ledger-consumer`** — a plain Kafka consumer (no dependency on any outbox library at all,
  deliberately — it only knows the wire format). Reads the message contract from the payload,
  records every delivery, tracks per-account order on `account_seq`, exposes a verification
  summary endpoint.
- **Postgres** — one instance, two databases (`ledger`, `ledger_consumer`).
- **Kafka** — single-node KRaft broker, topic `account-events` keyed by `accountId`.
- **nginx** — the only host-facing entrypoint for `ledger-service` (a scaled service can't publish
  a fixed host port itself).

## Prerequisites

- Java 21, Maven 3.9, Docker with at least 5 CPUs and 8 GB for the VM.
- For the default library only: outbox-spring-boot-starter checked out next to this project
  (`../outbox-spring-boot-starter`), versioned `1.1.0-SNAPSHOT` (`outbox.version` in `pom.xml`). The
  suite tests that working-tree build, uncommitted changes included, never the published `1.0.0`.

The harness itself (`ledger-domain`, `ledger-consumer`, `perf-instrumentation`, `perf-runner`) does
not depend on any outbox library: `mvn package` builds it with none installed. Each library's modules
are in a Maven profile, `sut-<adapter>`, and `perf.sh` turns on the one for `--adapter`:

```bash
mvn package                                  # the harness only
mvn -P sut-aliwassouf-starter package        # plus outbox-spring-boot-starter's modules
```

## Quick start

```bash
# once, in the library: give the build under test a version that can't replace the release
(cd ../outbox-spring-boot-starter && mvn versions:set -DnewVersion=1.1.0-SNAPSHOT -DgenerateBackupPoms=false)

./scripts/install-library.sh                         # installs the library, writes perf-out/build-info.json
./scripts/perf.sh --scale smoke --scenarios S1,S7    # a quick run; opens the report
./scripts/perf.sh --scale full --scenarios all --repeat 3
```

Run `install-library.sh` again after every library change: `perf.sh` refuses a build whose sources
changed since install (or pass `--allow-stale`, and the report says STALE BUILD). Each run writes
`perf-out/<run-id>/results.json`, `<scenarios>-<run date>-<run time>.html`, the self-contained report (e.g. `S19-20261213-113952.html`), traces and JFR recordings.

Options: `--scenarios S1,S7|all`, `--scale smoke|full`, `--repeat N`, `--accept-baseline` (stores
this run as the baseline of its version line in `perf-baselines/`), `--allow-stale`, `--skip-build`.
The exit code is non-zero when an invariant or expectation fails. `S16` (release vs SNAPSHOT) is
optional and not part of `all`.

Scenarios are YAML in `perf-runner/src/main/resources/scenarios/` (a file with the same id in
`perf-runner/scenarios-extra/` overrides one without a rebuild); expectations are in
`perf-runner/src/main/resources/expectations.yaml`.

Smoke scale caps every topology at 4 replicas (the report says "smoke: replicas capped at 4").

### Library fixes L8 to L11

| Scenario | Proves | Checks |
|---|---|---|
| `S19` clock skew (C + E) | L8: one replica's clock off by +20s, +5s, -20s (compose profile `skew`, `PERF_CLOCK_SKEW`); in both modes a skewed `java.time.Clock` under the `OutboxClock` bean. The E control variant (`outbox.clock.source=LOCAL`) must FAIL C21 (`expectFail`), which proves the check | C21, C12, C15, C6 |
| `S23` deep backlog | L9: 200k PENDING versions on 10 accounts + 100k on 100k accounts, then 10 replicas; claim query panel (CLAIM_BATCH p50/p99 against depth, the `/* outbox_claim */` row of pg_stat_statements, EXPLAIN of the live statement) | claim p99, drain model |
| `S7`, `S25` | L10: a gracefully stopped (or scaled-down) replica's rows are PENDING or terminal within grace + poll + margin | C19 |
| `S26` long outage | L11: Kafka cut for 30 min, then `POST /perf/requeue-failed` (OutboxAdministration) | C1, C3 after recovery; requeued / skipped |

```bash
./scripts/perf.sh --scale smoke --scenarios S19,S23,S7,S25,S26
```

C12, C15, C19 and C21 read the **audit trail** (H1): with `audit: true` in a scenario, the runner sets
`PERF_AUDIT=true` and Flyway also applies `ledger-sut-aliwassouf/src/main/resources/db/migration/perf`
(`outbox_event_audit` and its trigger, `db_time = clock_timestamp()`), so every state change is
recorded on the database's clock. Without it those invariants are SKIP; the report labels each
scenario "audit trigger on/off". Each invariant has synthetic unit tests that make it fail
(`perf-runner/src/test/.../AuditChecksTest.java`).

To poke at the stack by hand:

```bash
docker compose up -d --scale ledger-service=3
curl -X POST localhost:8080/accounts -H 'Content-Type: application/json' -d '{"ownerName":"Alice"}'
curl localhost:8081/verification/summary
```

See each subproject's own README (`ledger-sut-aliwassouf/README.md`, `ledger-consumer/README.md`) for
details on that service specifically.

## Testing another outbox library

The harness runs the same scenarios against any outbox library that stores its outbox in
PostgreSQL, and grades each library only on what it claims (design:
`outbox-perf-harness-any-library.md`). Three pieces are library-neutral:

- **The message contract.** Every event carries `transactionId` (business_tx_id), `accountId` and
  `accountSeq` in its payload. `accountSeq` is assigned by the application (`account.event_seq`)
  under the account's row lock, in the business transaction. C1, C2, C3, C5 and C11 compare the
  business tables with what the consumer received on these fields, so they hold for any library,
  and order is never judged on a library's own version column.
- **`ledger-domain`.** Accounts, the HTTP API and the business transaction call one interface,
  `OutboxPort.publish(AccountTransactionRecordedPayload)`, inside the transaction.
- **The adapter** (`perf-runner/.../adapter`). `OutboxAdapter` says which module to build, which
  `Feature`s the library claims, how to read its outbox rows in one normalised shape
  (`id, account_id, business_tx_id, aggregate_version, status, attempts, created_at, updated_at`,
  status one of PENDING, PROCESSING, PUBLISHED, FAILED), and where its metrics, audit trail and
  claim statement are. An invariant whose feature is missing is a SKIP with the reason (C6 needs
  ATTEMPTS and RELAY_TRACE, C8 PARTITIONS, C12 and C21 CLAIM_OWNERSHIP, and so on). So is a whole
  scenario whose setup needs one (a preload needs PRELOAD, a requeue REQUEUE, aged rows CLEANUP).
  The report opens with the adapter, its features and every SKIP with its reason.

```bash
./scripts/perf.sh --adapter aliwassouf-starter --scale smoke --scenarios S1,S7   # the default
```

To add a library:

1. Add a module `ledger-sut-<library>`: a Spring Boot app whose application class is in
   `space.aliwassouf.ledgerdemo.service`, depending on `ledger-domain`, with one `OutboxPort` bean
   and the library's relay (or CDC connector) sending each event's payload unchanged to
   `account-events`, keyed by account id. It maps the scenario knobs (`BATCH_SIZE`, `POLL_INTERVAL`,
   ...) to the library's settings. It also has the library's own migrations; versions 4 and 5 are
   `ledger-domain`'s (`db/migration/domain`). It exposes `/perf/node` (readiness and replica
   samples), `/perf/chaos` and `/perf/multi-publish` when scenarios use them, and
   `/actuator/prometheus`. Copy the Dockerfile.
2. Add an `OutboxAdapter` and register it in `OutboxAdapters`. Fill in its features from the
   library's docs and code, not from memory.
3. Add a profile `sut-<adapter name>` to the root `pom.xml` listing the module (and any tracing
   module that depends on the library, like `perf-instrumentation-aliwassouf`). Keep the library
   out of the harness modules, so the harness still builds without it.
4. Run with `--adapter <name>`. Compose builds `ledger-service` from `SUT_MODULE`, which the runner
   sets from the adapter. Provenance checks 1 to 4 (`install-library.sh`) and perf-embedded (mode E)
   are for outbox-spring-boot-starter only; with another library the report says the build was not
   verified, and mode E is skipped.

## Project layout

```
pom.xml                  aggregator: the harness modules, plus one profile per library (sut-<adapter>);
                         outbox.version selects outbox-spring-boot-starter's build under test
docker-compose.yml       postgres, kafka, toxiproxy, ledger-service, ledger-consumer, nginx (pinned, with limits);
                         ledger-service-skewed (profile "skew", PERF_CLOCK_SKEW, S19)
docker-compose.perf.yml  perf profile (blocking @Scheduled jobs for S15)
nginx/nginx.conf         reverse proxy to ledger-service, dynamic DNS so it fans out across replicas
toxiproxy/               DB and Kafka links used for brownouts (S12)
scripts/
  init-db.sql            creates the ledger + ledger_consumer databases
  install-library.sh     installs the library build under test and records its provenance
  perf.sh                builds on the host and runs perf-runner
ledger-domain/           library-neutral ledger: accounts, REST API, business transaction, account_seq,
                         OutboxPort; db/migration/domain
ledger-sut-aliwassouf/   the system under test for outbox-spring-boot-starter (compose service ledger-service):
                         OutboxPort, Kafka handler, chaos transport, /perf endpoints, outbox DDL;
                         db/migration/perf (H1 audit, only with PERF_AUDIT=true)
ledger-consumer/         plain Kafka consumer (subscriber side), stores every delivery
perf-instrumentation/    NDJSON tracing and clock alignment, no outbox library; shared by every service
perf-instrumentation-aliwassouf/
                         outbox-spring-boot-starter's relay trace hooks (claims, completions, partitions)
perf-runner/             scenarios, load generator, samplers, faults, invariants, metrics, HTML report;
                         adapter/ (OutboxAdapter, Feature, one adapter per library)
perf-embedded/           outbox-spring-boot-starter only: N relay instances in one JVM against Testcontainers Postgres (C4, exact timing)
```
