# Event Gateway — Reference Architecture for Event-Driven Systems

![Go](https://img.shields.io/badge/Go-1.25-00ADD8?logo=go&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.6%20(KRaft)-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![JSON Schema](https://img.shields.io/badge/JSON%20Schema-Draft--07-000000?logo=json&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-v2-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green.svg)

A production-inspired **reference architecture and proof of concept (PoC)** for **choreographed Sagas** in event-driven microservices. It delivers contract governance, two-level transactional reliability, idempotent consumption, dead-letter handling, and correlation-based observability through a **domain-agnostic Event Gateway** — without turning the gateway into a central orchestrator.

> **Academic Thesis (Completed):** This repository accompanies the B.Sc. in Information Systems undergraduate thesis (*Trabalho de Conclusão de Curso — TCC*) at the **Federal Institute of Education, Science and Technology of Goiás (IFG)**, Campus Goiânia, Brazil (2026).
>
> **Thesis PDFs:**
> - [Read the thesis in English (PDF)](./thesis-event-gateway-en.pdf)
> - [Leia a monografia em Português (PDF)](./thesis-event-gateway-pt.pdf)
>
> **Showcase Note:** This is my personal showcase copy maintained for portfolio exposure following the completion of the thesis. Co-authored with **[Victor Hugo Vieira Cruz](https://github.com/victorvcruz)** (original repository: [victorvcruz/event-gateway](https://github.com/victorvcruz/event-gateway)). See [Authors & Credits](#authors--credits).

---

## Why Event Gateway?

Choreographed Sagas maximize service autonomy and loose coupling, but fail painfully at the boundaries between local transactions, message contracts, and delivery:

- A service commits to its database, then crashes before publishing the event (**dual-write loss**).
- A schema change silently breaks downstream consumers (**contract drift**).
- At-least-once delivery triggers duplicate payments, reservations, or refunds (**missing idempotency**).
- Without correlation and event logs, debugging a stalled Saga requires piecing together scattered logs (**poor observability**).

**Event Gateway** solves these cross-cutting infrastructure concerns in one place while keeping **100% of business decisions inside the domain services**.

- **Contract validation (fail-closed):** JSON Schema draft-07 backed by Confluent Schema Registry (`FULL_TRANSITIVE` compatibility, 5-min cache TTL). Invalid or unknown events return `422 application/problem+json` and are never persisted or dispatched.
- **Two-level Transactional Outbox:** Atomic write-with-intent at both the producer service boundary (`service.outbox`) and the Gateway boundary (`gateway_db.outbox`), plus per-subscriber delivery tracking (`dispatch_outbox`).
- **Reliable HTTP dispatch & Dead Letter:** Exponential backoff retries with `FOR UPDATE SKIP LOCKED` concurrent workers; exhausted retries and unprocessable Kafka records are atomically stored in `dead_letter`.
- **Passive auditability:** Every acceptance (`RECEIVED`) and confirmed delivery (`DISPATCHED`) is logged in `event_log` indexed by `correlation_id`.
- **Static routing only:** `gateway-config.yaml` maps `event_type -> [callback_urls]`. No workflow state machines, no branching rules, no hidden orchestration.

Business services speak **pure HTTP** — they have no runtime dependency on Kafka, Schema Registry, or one another.

---

## Key Experimental Results

All results come from the reproducible experimental suite in `experiments/` (single local node, 5 repetitions × 100 transactions = 500 observations per condition, seeded bootstrap & 95% Wilson intervals).

| Experiment | What Was Tested | Key Result |
| :--- | :--- | :--- |
| **A — Loss & Consistency** | `SIGKILL` on Kafka broker before load: direct write vs. Outbox | Direct write: **100.00% loss** (500/500 lost). Outbox: **0.00% observed loss**, **100.00% completeness**. |
| **B — Latency Overhead** | Full Gateway path (`POST /events`) vs. baseline decode & schema validation | P50: **6.82 ms**, P95: **12.11 ms**, P99: **14.16 ms** (budget: P95 < 250 ms, P99 < 500 ms), **0 errors**. |
| **C — Outage Recovery** | Gateway or Kafka outage (30 s, 60 s, 120 s) with retrying worker paused | **100.00% convergence**, 0 loss. Mean MTTR after readiness: **~9.25 s** (Gateway), **~13.84 s** (Kafka). |
| **C2 — Extended Retry** | 60 s & 120 s outages **without** pausing worker (10 retries, 151 s budget) | **100.00% convergence** across all 2,000 transactions, 0 DLQ rows. |
| **D — Saga Completeness** | Happy path, payment failure, and insufficient stock (500 sagas each) | **100.00% completeness** (1,500/1,500), all compensations verified, 0 pending outboxes, 0 DLQ rows. |

*Complementary qualitative verification:* 29 Go test packages (real PostgreSQL in containers) and a Toxiproxy + crash-failpoint chaos suite (`make chaos`) verifying commit-before-202, idempotent compensations, out-of-order joins, and sibling subscriber isolation.

> See the full statistical treatment, threats to validity, and Appendix trace in [thesis-event-gateway-en.pdf](./thesis-event-gateway-en.pdf).

---

## Sample Saga Flow (E-Commerce)

Five autonomous Go microservices communicating exclusively through events:

```text
Client ─► OrderService ──[order.created]──► Event Gateway ──► PaymentService
                                                          └──► InventoryService

PaymentService   ──[payment.processed]──► Event Gateway ──► FulfillmentService
InventoryService ──[stock.reserved]────► Event Gateway ──► FulfillmentService

FulfillmentService (joins both) ──[order.fulfilled]──► Event Gateway ──► NotificationService
                                                                     └──► OrderService
```

Compensating flows emit `payment.failed`, `stock.failed`, `order.cancelled`, `stock.released`, and `payment.refunded`. Reverse arrival orders (e.g., `payment.failed` arriving before `order.created`) are handled safely via persisted markers (`SKIPPED`).

---

## Architectural Patterns Implemented

| Pattern | Location | Guarantee |
| :--- | :--- | :--- |
| **Transactional Outbox (Level 1)** | `outbox` table in each producer service | Domain state and publish intent commit atomically |
| **Transactional Outbox (Level 2)** | `outbox` table in `gateway_db` | Accepted event survives Kafka outages |
| **Per-Subscriber Dispatch Outbox** | `dispatch_outbox` in `gateway_db` | Sibling failure never replays already-succeeded subscribers |
| **Idempotent Consumer** | Natural constraints + compensation request tables | At-least-once redeliveries produce a single business effect |
| **Correlation Partition Key** | `correlation_id` key on Kafka topics | Per-topic relative ordering and end-to-end Saga correlation |
| **Passive Event Log** | `event_log` in `gateway_db` | Reconstructable timeline per `correlation_id` |
| **Atomic Dead Letter Queue** | `dead_letter` in `gateway_db` | Exhausted retries and invalid Kafka records preserved for audit |
| **Schema Registry (fail-closed)** | `schema-init` + `internal/schema` | Versioned JSON Schema contracts with `FULL_TRANSITIVE` policy |

---

## Repository Structure

Multi-module Go monorepo unified with `go.work`:

```text
event-gateway/
├── thesis-event-gateway-en.pdf  # Complete thesis (English)
├── thesis-event-gateway-pt.pdf  # Complete thesis (Portuguese)
├── gateway/                     # Event Gateway (server, worker, schema-init, migrations)
├── order-service/               # Public API & order lifecycle
├── payment-service/             # Charge & refund simulation
├── inventory-service/           # Stock reservation & release
├── fulfillment-service/         # Order-agnostic payment + stock join
├── notification-service/        # Terminal sink (no worker/outbox)
├── shared/                      # Shared envelopes, logging, PostgreSQL & outbox helpers
├── infrastructure/              # Docker Compose, gateway-config.yaml, Prometheus/Grafana
├── tests/                       # Integration, out-of-order & chaos test suite
├── experiments/                 # Reproducible A–D & C2 benchmark harness + raw artifacts
├── go.work                      # Go multi-module workspace
└── Makefile                     # Build, smoke, schema, chaos & experiment commands
```

Each producing service provides three binaries:
- `cmd/server/` — HTTP ingestion/dispatch (`POST /events` on Gateway; `POST /dispatch` on services)
- `cmd/worker/` — Outbox relay (`FOR UPDATE SKIP LOCKED`)
- `cmd/migrations/` — Database migrations via `golang-migrate`

The Gateway also includes `cmd/schema-init/`, an idempotent job that publishes the nine versioned JSON Schemas before runtime processes start.

---

## Quick Start

**Prerequisites:** Docker & Docker Compose v2.

```bash
cd infrastructure
docker compose up -d --build
cd ..
make smoke-saga
```

> Local Compose sets `DISPATCH_TOKEN=local-dev-dispatch-token` by default. In non-local environments, inject a shared secret into `gateway-worker` and all five services (`X-Gateway-Token` header).

### Local Endpoints

| Service | URL |
| :--- | :--- |
| Event Gateway | http://localhost:8080 |
| OrderService | http://localhost:8081 |
| PaymentService | http://localhost:8082 |
| InventoryService | http://localhost:8083 |
| FulfillmentService | http://localhost:8084 |
| NotificationService | http://localhost:8085 |
| Schema Registry | http://localhost:8181 |
| Prometheus | http://localhost:9099 |
| Grafana | http://localhost:3000 (`admin` / `admin`) |

---

## Common Workflows

### Schema Governance

Schemas in `gateway/internal/schema/schemas/` are registered as `tcc-poc.<event_type>-value` (`schemaType=JSON`, compatibility `FULL_TRANSITIVE`).

```bash
make schemas-register
make schemas-list
make schemas-compat-test
```

### Chaos & Resilience Suite

Runs an isolated Compose stack with **Toxiproxy** network faults and build-tagged **crash failpoints** (`-tags chaos`, exit code 137 between `COMMIT` and ACK/response):

```bash
make chaos
make chaos-resilience
make chaos-crash
make chaos-scenario SCENARIO=lost-ack
make chaos-scenario SCENARIO=kafka-consumer-before-offset
make chaos-scenario SCENARIO=schema-registry-outage
make chaos-down
```

### Reproducible Quantitative Experiments (A–D)

Runs the isolated `event-gateway-experiments` stack with k6 2.1.0 and 1s Prometheus scraping:

```bash
make experiments-dry-run
make experiment EXPERIMENT=A
make experiments
make experiments-analyze RUN_ID=<run_id>
```

See [experiments/README.md](experiments/README.md) for full methodology, oracles, and artifact layout.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| Language | Go 1.25 |
| Messaging | Apache Kafka 7.6 (KRaft mode) |
| Schema Registry | Confluent Schema Registry 7.6 |
| Database | PostgreSQL 16 (database-per-service) |
| Contract Format | JSON Schema (draft-07) |
| Observability | Prometheus + Grafana |
| Load & Chaos Testing | k6 2.1, Toxiproxy |
| Infrastructure | Docker Compose v2 |

---

## Authors & Credits

This project was developed as a joint B.Sc. thesis in Information Systems at the **Instituto Federal de Goiás (IFG)** — Campus Goiânia.

- **Filipe Moreira Coelho** — Co-author & maintainer of this showcase repository — [GitHub @Filipe-m](https://github.com/Filipe-m)
- **Victor Hugo Vieira Cruz** — Co-author & original repository creator — [GitHub @victorvcruz](https://github.com/victorvcruz) · Original repo: [victorvcruz/event-gateway](https://github.com/victorvcruz/event-gateway)
- **Advisor:** Prof. Dr. Otávio Calaça Xavier — Academic Areas Department IV, IFG

If you find this architecture, experimental protocol, or thesis helpful, please consider starring both this repository and [Victor's original repository](https://github.com/victorvcruz/event-gateway).

---

## License

MIT — see [LICENSE](LICENSE).
