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

- **`ledger-service`** — the outbox-spring-boot-starter consumer. REST API for account
  operations (deposit/withdraw/transfer), publishes an outbox event per mutation inside the same
  transaction as the business write, relayed to Kafka by the library. Scaled to 10 replicas behind
  nginx to exercise the library's partitioned horizontal-scaling relay.
- **`ledger-consumer`** — a plain Kafka consumer (no dependency on the outbox library at all,
  deliberately — it only knows the wire format). Dedupes by `outbox_event_id`, tracks per-account
  ordering, exposes a verification summary endpoint.
- **Postgres** — one instance, two databases (`ledger`, `ledger_consumer`).
- **Kafka** — single-node KRaft broker, topic `account-events` keyed by `accountId`.
- **nginx** — the only host-facing entrypoint for `ledger-service` (a scaled service can't publish
  a fixed host port itself).

## Prerequisites

- Java 21, Maven 3.9, Docker with at least 5 CPUs and 8 GB for the VM.
- The outbox library checked out next to this project (`../outbox-spring-boot-starter`), versioned
  `1.1.0-SNAPSHOT` (`outbox.version` in `pom.xml`). The suite tests that working-tree build,
  uncommitted changes included, never the published `1.0.0`.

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
`PERF_AUDIT=true` and Flyway also applies `ledger-service/src/main/resources/db/migration/perf`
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

See each subproject's own README (`ledger-service/README.md`, `ledger-consumer/README.md`) for
details on that service specifically.

## Project layout

```
pom.xml                  aggregator; outbox.version selects the library build under test
docker-compose.yml       postgres, kafka, toxiproxy, ledger-service, ledger-consumer, nginx (pinned, with limits);
                         ledger-service-skewed (profile "skew", PERF_CLOCK_SKEW, S19)
docker-compose.perf.yml  perf profile (blocking @Scheduled jobs for S15)
nginx/nginx.conf         reverse proxy to ledger-service, dynamic DNS so it fans out across replicas
toxiproxy/               DB and Kafka links used for brownouts (S12)
scripts/
  init-db.sql            creates the ledger + ledger_consumer databases
  install-library.sh     installs the library build under test and records its provenance
  perf.sh                builds on the host and runs perf-runner
ledger-service/          outbox-spring-boot-starter consumer (publisher side), chaos transport, /perf endpoints;
                         db/migration/perf (H1 audit, only with PERF_AUDIT=true)
ledger-consumer/         plain Kafka consumer (subscriber side), stores every delivery
perf-instrumentation/    NDJSON tracing of the relay, shared by the services and perf-embedded
perf-runner/             scenarios, load generator, samplers, faults, invariants, metrics, HTML report
perf-embedded/           N relay instances in one JVM against Testcontainers Postgres (C4, exact timing)
```
