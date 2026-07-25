# Outbox Ledger Demo

A multi-instance financial-ledger system used to validate
[`outbox-spring-boot-starter`](https://github.com/Ali-Wassouf/outbox-spring-boot-starter) under
real conditions — 10 concurrent service instances writing to a shared Postgres database, publishing
through the transactional outbox pattern to Kafka, consumed by a separate service. This isn't a
ledger app in its own right; it exists to exercise the library's horizontal-scaling partitioning,
delivery guarantees, ordering trade-offs, and crash recovery under real Dockerized load — not just
the library's own unit/integration tests exercising it in isolation.

See [`plan.md`](plan.md) for the original design spec, [`PROGRESS.md`](PROGRESS.md) for build
history and current status, and [`lib-feedback.md`](lib-feedback.md) for every library issue found
along the way (all since fixed upstream).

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

- Java 21, Maven, Docker/Docker Compose.
- That's it — `outbox-spring-boot-starter` is published to Maven Central (since v1.0.0), no local
  install needed.

## Quick start

```bash
docker compose up -d --build             # postgres, kafka, kafka-init, ledger-service, ledger-consumer, nginx
                                          # (single replica each — see below to scale)

curl -X POST localhost:8080/accounts -H 'Content-Type: application/json' -d '{"ownerName":"Alice"}'
curl localhost:8081/verification/summary
```

To match the full validation scenario (10 `ledger-service` replicas, partitioning enabled):

```bash
docker compose up -d --build kafka-init ledger-consumer nginx --scale ledger-service=10
./scripts/load-test.sh     # concurrent mixed deposit/withdraw/transfer load
./scripts/verify.sh        # instance registration, partition disjointness, lost-event/double-processing/ordering checks
./scripts/crash-test.sh    # self-contained: kills one instance mid-load, verifies recovery
```

See each subproject's own README (`ledger-service/README.md`, `ledger-consumer/README.md`) for
details on that service specifically, and `PROGRESS.md` for exact commands, known gotchas, and
what's been verified so far.

## Project layout

```
docker-compose.yml       postgres, kafka, kafka-init, ledger-service, ledger-consumer, nginx
nginx/nginx.conf          reverse proxy to ledger-service, dynamic DNS resolution (not a static
                          upstream) so it actually fans out across scaled replicas
scripts/
  init-db.sql              creates the ledger + ledger_consumer databases
  vendor-outbox-deps.sh     not needed for normal use (outbox-spring-boot-starter is on Maven
                            Central) - only for testing against a local, unreleased library build
  load-test.sh              concurrent mixed-operation load generator
  verify.sh                 runs the verification checks, prints PASS/FAIL
  crash-test.sh              self-contained crash-recovery scenario
ledger-service/            outbox-spring-boot-starter consumer (publisher side) - see its own README
ledger-consumer/           plain Kafka consumer (subscriber side) - see its own README
```
