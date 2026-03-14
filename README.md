# FlowMaster — Distributed Workflow Orchestration (Saga over Kafka)

FlowMaster is a production-structured **distributed workflow orchestration** demo that implements the **Saga Pattern (orchestration)** using **Kafka** and **Node.js microservices**.

Loan approval pipeline:

**Verify ID → Credit Check → Loan Approval**

If any step fails, the orchestrator triggers **compensation** to rollback prior completed steps.

## Architecture

```mermaid
flowchart LR
  API[Orchestrator REST API] --> ORCH[Orchestrator Service]
  ORCH -->|workflow_commands| K[(Kafka)]
  K --> VS[Verification Service]
  K --> CS[Credit Service]
  VS -->|verification_events| K
  CS -->|credit_events| K
  ORCH -->|compensation_events| K
  VS -->|compensation_events (compensation_verify_id_done)| K
  CS -->|compensation_events (compensation_credit_check_done)| K
  ORCH <--> PG[(Postgres: event store + outbox)]
  ORCH <--> R[(Redis: cache + BullMQ)]
  VS <--> R
  CS <--> R
  ORCH --> P[Prometheus]
  VS --> P
  CS --> P
  ORCH --> J[Jaeger (OTLP)]
  VS --> J
  CS --> J
```

## Kafka Topics

- **`workflow_commands`**: commands emitted by orchestrator (start step, terminal outcomes)
- **`verification_events`**: results emitted by verification service
- **`credit_events`**: results emitted by credit service
- **`compensation_events`**: compensation commands and compensation completion events

## Saga sequence (happy path)

```mermaid
sequenceDiagram
  participant C as Client
  participant O as Orchestrator
  participant K as Kafka
  participant V as Verification Service
  participant R as Credit Service

  C->>O: POST /workflows
  O->>K: workflow_commands:start_verification
  K->>V: start_verification
  V->>K: verification_events:verification_success
  K->>O: verification_success
  O->>K: workflow_commands:start_credit_check
  K->>R: start_credit_check
  R->>K: credit_events:credit_check_success
  K->>O: credit_check_success
  O->>O: Mark COMPLETED
```

## Failure scenario (compensation)

Example:

1) Verification succeeds  
2) Credit check fails  
3) Orchestrator emits `compensation_events:revert_verification`  
4) Verification service undoes state and emits `compensation_events:compensation_verify_id_done`  
5) Orchestrator marks workflow **FAILED** (after compensation completes)

```mermaid
sequenceDiagram
  participant O as Orchestrator
  participant K as Kafka
  participant V as Verification Service
  participant R as Credit Service

  O->>K: start_verification
  K->>V: start_verification
  V->>K: verification_success
  K->>O: verification_success
  O->>K: start_credit_check
  K->>R: start_credit_check
  R->>K: credit_check_failed
  K->>O: credit_check_failed
  O->>K: revert_verification
  K->>V: revert_verification
  V->>K: compensation_verify_id_done
  K->>O: compensation_verify_id_done
  O->>O: Mark FAILED
```

## Reliability / fault-tolerance features

- **Outbox pattern**: orchestrator writes outgoing Kafka messages to `outbox_events` in Postgres, then publishes asynchronously.
- **Event store**: orchestrator records all workflow events in `workflow_events`.
- **Crash recovery**: on restart, orchestrator replays `workflow_events` and re-issues the in-flight step/compensation command (safe due to idempotency).
- **Idempotency**: worker services store per-workflow step completion markers in Redis and safely re-emit success on duplicates.
- **Retries**: worker services use BullMQ with exponential backoff; orchestrator schedules timeout retries for steps that don’t produce a result event.
- **Circuit breaker**: worker services use a breaker around Kafka produce to prevent retry storms when Kafka is unhealthy.

## Observability

- **Prometheus**:
  - `workflow_latency_seconds`
  - `workflow_failures_total`
  - `step_execution_time_seconds`
  - plus default Node metrics
- **Jaeger tracing** via OpenTelemetry OTLP HTTP exporter (all services).

## Repository layout

```
flowmaster/
├ orchestrator/
├ verification-service/
├ credit-service/
├ shared/
├ docker-compose.yml
├ workflow.yaml
└ README.md
```

## Run (Docker)

This repo ships a `docker-compose.yml` that starts:

- Kafka + Zookeeper
- Postgres
- Redis
- Jaeger
- Prometheus
- Orchestrator + worker services

Run from the `flowmaster/` directory:

```bash
docker compose up --build
```

Useful UIs:

- Jaeger: `http://localhost:16686`
- Prometheus: `http://localhost:9090`

## Run (Local without Docker)

If you don’t have Docker available, you can still run services locally, but you must provide:

- `KAFKA_BROKERS`
- `POSTGRES_URL` (orchestrator only)
- `REDIS_URL`
- `OTEL_EXPORTER_OTLP_ENDPOINT` (optional)

From `flowmaster/`:

```bash
npm install
npm run dev:orchestrator
npm run dev:verification
npm run dev:credit
```

## API usage

Start a workflow:

```bash
curl -X POST http://localhost:3000/workflows ^
  -H "Content-Type: application/json" ^
  -d "{\"applicant\":{\"name\":\"Ava\",\"ssn_last4\":\"1234\"}}"
```

Query status:

```bash
curl http://localhost:3000/workflows/<workflow_id>
```

Health checks:

```bash
curl http://localhost:3000/health
curl http://localhost:3001/health
curl http://localhost:3002/health
```

Metrics:

```bash
curl http://localhost:3000/metrics
```

## Notes on scale (10,000 workflows/hour target)

- Partitioning strategy: Kafka messages use `workflow_id` as the message key, enabling consistent ordering per workflow.
- Consumers: services run in **consumer groups** (safe to scale horizontally).
- Orchestrator state: `GET /workflows/:id` uses Redis caching with short TTL to reduce Postgres load.

