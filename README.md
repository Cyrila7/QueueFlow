# QueueFlow

**A Java/Spring Boot asynchronous job processing system built to explore reliable background work.**

QueueFlow accepts jobs through a REST API, persists their state in PostgreSQL, and uses RabbitMQ workers to process them asynchronously. It handles duplicate submissions and transient failures while keeping an auditable job status in the database.

> **Status:** Work in progress. The backend, retries, and dead-letter queue are implemented; a dashboard, CI, outbox, and crash recovery are not.

## Architecture

```text
Client
  | POST /jobs, GET /jobs/{id}
  v
Spring Boot API ---> PostgreSQL (job state, attempts, idempotency)
  |
  | publish job ID after DB commit
  v
RabbitMQ main queue ---> Worker ---> COMPLETED
                             |
                             | transient failure (up to 3 attempts)
                             v
                        Delay queues (2s / 4s)
                             |
                             +----> Main queue
                             |
                             | permanent / exhausted failure
                             v
                         FAILED in PostgreSQL
                             |
                             v
                       RabbitMQ dead-letter queue
```

## Implemented

- REST endpoints for submitting jobs and checking status.
- PostgreSQL persistence and idempotency-key checks for duplicate submissions.
- RabbitMQ producer and worker with manual ACK/NACK handling.
- Maximum **three** processing attempts; transient failures retry via broker-managed **2s / 4s** delay queues.
- Row locking during claims to prevent concurrent workers from claiming the same job.
- Durable dead-letter exchange and queue for permanent failures and exhausted retries.
- Docker Compose for local PostgreSQL and RabbitMQ.
- **29 automated tests passed** in the documented local verification on November 29, 2026, including broker-backed retry and DLQ tests.

## Tech stack

**Java 21 · Spring Boot · PostgreSQL · RabbitMQ · Maven · Docker Compose**

## Run locally

Requires Java 21 and Docker Desktop with Docker Compose.

```bash
docker compose up -d
./mvnw spring-boot:run
```

PostgreSQL is exposed at `localhost:5433`; RabbitMQ management UI is at `http://localhost:15672`.

**Important:** The dead-letter routing policy is not automatically installed by Spring Boot. Follow **[DLQ migration instructions](docs/dlq-migration.md)** before relying on dead-letter delivery.

### Tests

```bash
docker compose up -d
./mvnw -B clean test
```

Integration tests require the local PostgreSQL and RabbitMQ services.

## Known limitations and next steps

- Database commit and broker publication are not atomic; a **transactional outbox** is planned.
- Worker crash recovery and full external side-effect idempotency are not implemented.
- DLQ messages are retained for investigation, but automatic replay is not implemented.
- RabbitMQ policy setup is currently manual; classic-queue dead-letter transfers are not guaranteed lossless.
- Planned: monitoring, React/TypeScript dashboard, application containerization, and GitHub Actions.

See **[PROGRESS.md](PROGRESS.md)** for verified milestones, test results, and detailed tradeoffs.

## Why I built it

I wanted to understand how real backend services handle long-running tasks, retries, duplicate requests, and failures—by implementing and testing the behavior instead of just reading about it.

Built by [Cyril Annoh](https://github.com/Cyrila7).
