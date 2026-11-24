# QueueFlow progress

Last updated: November 24, 2026.

Target: resume-ready MVP by December 1, 2026, without sacrificing understanding or correctness.

Repository: https://github.com/Cyrila7/QueueFlow  
Initial commit: `76803d4`.

## Completed

- Spring Boot project generated; Java 21 and Maven verified; initial dependencies installed.
- Docker Desktop and Docker Compose installed.
- PostgreSQL 17 and RabbitMQ 4 configured in `compose.yaml`; both containers started successfully.
- PostgreSQL host port conflict resolved with host port 5433 mapped to container port 5432.
- RabbitMQ management dashboard verified.
- Git repository initialized; initial commit created and pushed to GitHub.
- Codex installed and repository inspection completed.
- Project instructions and progress documentation created.
- Milestone 1 verified: Spring Boot connects to PostgreSQL and RabbitMQ with environment-overridable local settings; Hibernate and Actuator configured.
- Milestone 2 verified: `Job`, `JobStatus`, `JobType`, and `JobRepository` implemented with PostgreSQL repository integration tests.
- Milestone 3 verified: validated request/response records, job service, and core REST API with safe idempotent submission.

Original setup and Git history claims reflect the developer-provided status. For milestone 1, both existing containers were independently confirmed running with `docker compose ps`.

## Current implementation

The repository contains a Spring Boot application entry point and a scaffold `contextLoads()` test. Application properties configure PostgreSQL and RabbitMQ with local defaults and environment variable overrides, Hibernate `ddl-auto=update`, `open-in-view=false`, and Actuator health/info exposure with component status visibility. Maven declares Actuator, AMQP, JPA, validation, Spring MVC, PostgreSQL, and corresponding test dependencies; no dependencies were added for milestone 1.

The `entity` package contains `Job`, `JobStatus`, and `JobType`; the `repository` package contains `JobRepository` with `findByIdempotencyKey`. Jobs use generated identity IDs, string enums, text payloads, PENDING/zero-attempt defaults, JPA lifecycle timestamps, and a database-enforced unique, non-null idempotency key. No dependencies were added for milestone 2.

Milestone 2 verification: `./mvnw -B test` passed all 4 tests (3 repository integration tests and the existing context test), with 0 failures/errors/skips. Tests verified persistence and retrieval, defaults, string enum storage, timestamp updates, and duplicate-key rejection against local PostgreSQL. Direct `psql` inspection confirmed Hibernate created `public.jobs` with all eight columns, identity primary key, timestamp columns, enum check constraints, and `uk_jobs_idempotency_key`. Test transactions rolled back; the table contained 0 rows afterward. These tests require an available PostgreSQL instance using the configured connection settings; identity sequence values may advance despite rollback. Non-failing Mockito/Java agent warnings remain.

Milestone 3 adds `CreateJobRequest` and `JobResponse` records, `JobService`, and `JobController`. POST /api/jobs returns 202 for creation, 200 for an identical duplicate, and 409 for reuse with different type or exact payload text. GET /api/jobs/{id} returns a job or 404; GET /api/jobs returns all jobs. Invalid requests return 400. Clients cannot set server-managed fields through the request DTO. New submissions return a PENDING snapshot with zero attempts; milestone 4 now processes jobs asynchronously.

Submission runs in an independent transaction. If PostgreSQL reports SQLSTATE 23505 for the named idempotency-key constraint, the failed insert transaction rolls back before a fresh transaction reads and compares the existing job. Other database failures are rethrown. No dependencies were added.

Milestone 3 verification: `./mvnw -B test` passed all 10 tests with 0 failures/errors/skips. Coverage includes service creation, duplicates/conflicts, retrieval/listing, MockMvc API status codes and validation, eight concurrent identical submissions using independent transactions resulting in one record, rollback-before-recovery ordering, and unrelated constraint-error propagation. Tests clean up only their UUID-keyed rows; existing repository tests roll back. The initial run failed because PostgreSQL and Docker Desktop were stopped; Docker Desktop and existing Compose services were started, then the full suite passed. Non-failing Mockito/Java agent warnings remain.

Limitations: tests require local PostgreSQL; listing is currently unpaginated; payload equality is exact string equality. Idempotent submission does not yet implement idempotent worker processing.

Milestone 3 readability refactor verified on November 16, 2026: replaced `var` in JobService/JobController with explicit types, simplified GET methods to call repository methods directly, and added beginner-friendly comments explaining submission transactions, flushing, rollback before recovery, and constraint checks. Submission transaction boundaries and API behavior are preserved. AGENTS.md now prefers explicit Java types. `./mvnw -B test` passed all 10 existing tests with 0 failures/errors/skips.

Not yet implemented: automatic crash recovery, full side-effect idempotency, or final DLQ; transactional outbox; custom metrics; frontend; CI; application containerization.

Verification: `./mvnw test` passed (1 test, 0 failures/errors/skips). `./mvnw -B spring-boot:run` started successfully. `/actuator/health` returned HTTP 200 with overall, `db`, and `rabbit` status `UP`; `/actuator/info` returned HTTP 200 with `{}` (no custom info configured). The verification application was stopped afterward; existing containers were left running. Maven required access outside the sandbox to its cache and local services. Tests emitted non-failing Mockito/Java dynamic-agent warnings.

## Local infrastructure

| Component | Local address/details |
| --- | --- |
| PostgreSQL | `localhost:5433`, database `queueflow` |
| RabbitMQ AMQP | `localhost:5672` |
| RabbitMQ management UI | `http://localhost:15672` |
| Development credentials | Defined in `compose.yaml` |
| Persistent storage | Named Docker volumes for both services |

## Remaining milestones

1. [x] Connect Spring Boot to PostgreSQL and RabbitMQ.
2. [x] Implement `Job`, `JobStatus`, `JobType`, and the repository.
3. [x] Implement the core REST API.
4. [x] Implement RabbitMQ asynchronous processing.
5. [ ] Complete reliability: retries/backoff and locked claims verified; final DLQ and full side-effect idempotency remain deferred.
6. [ ] Implement the transactional outbox.
7. [ ] Add monitoring and automated tests (test important behavior throughout development).
8. [ ] Build the React and TypeScript dashboard.
9. [ ] Containerize application services.
10. [ ] Configure GitHub Actions.
11. [ ] Complete README and architecture documentation.
12. [ ] Consider optional AWS deployment after the core MVP.

Next feature: agree the next reliability scope before implementation; final DLQ and outbox are not implemented.

## Milestone 4 — verified November 23, 2026

- RabbitConfig declares the durable queue queueflow.jobs (queue name override supports isolated integration tests).
- JobService raises a JobSubmitted event only for a new job. JobProducer handles it AFTER_COMMIT and publishes only the job ID as text through RabbitTemplate. Duplicate submissions do not republish. Existing independent submission and recovery transactions are preserved.
- JobWorker consumes IDs with manual acknowledgments. It commits PROCESSING and increments attemptCount once, logs simulated work, then commits COMPLETED before acknowledging. Missing or non-PENDING jobs are skipped and acknowledged.
- Runtime failures are logged and rejected without requeueing; no retries, DLQ, outbox, Redis, or frontend were added. A failure after PROCESSING may leave that status in the database. Concurrent worker claiming and crash recovery are not guaranteed yet.
- Spring AMQP was already available; its duplicate pom.xml declaration was removed. No new dependencies were required.
- Existing API integration tests mock the producer and disable consumption to preserve deterministic API assertions. New messaging integration tests use a UUID-named queue and clean up only that queue and their own jobs.
- Verification: ./mvnw -B clean test passed all 13 tests (0 failures/errors/skips), including all 10 existing tests and 3 live PostgreSQL/RabbitMQ tests for ID-only publishing/no duplicate publishing, rollback suppression, and successful listener processing. Docker Desktop and the existing containers were started for verification. Test listener startup/type issues were corrected before the successful clean run.

Known delivery limitation: PostgreSQL commit and RabbitMQ publishing are separate operations. A process crash or publish failure after commit can leave a PENDING job without a message; duplicates intentionally do not republish. A publish exception can reach the HTTP caller even though the job was committed. Broker confirms/routing verification and transactional outbox are not implemented yet. Worker failures are discarded from the queue for now and are not automatically recovered.

## Milestone 5 retry reliability — verified November 24, 2026

Implemented the approved retry subset; the final DLQ remains deferred.

- Maximum three work attempts per job, counted in PostgreSQL before work starts. Retry timing is now 2 seconds and 4 seconds, superseding the original 5/10-second instructions.
- Durable per-delay queues use fixed TTL and dead-letter routing back to the existing main queue. Workers never sleep for backoff; broker delays are minimums, not exact execution times.
- JobRepository uses a pessimistic row lock during claims. Job.nextAttemptAt is internal scheduling state and does not change response DTOs or submission idempotency.
- Only TransientJobException from JobProcessor triggers retries. Other work exceptions are permanent; permanent and exhausted failures commit FAILED. Infrastructure errors are handled separately.
- JobProducer publishes persistent ID-only messages with correlated confirms and mandatory routing, checking both confirmation and returned messages. Confirmation waiting is bounded at five seconds; it is not a backoff wait.
- Early deliveries are republished to a delay queue without incrementing attempts and acknowledged only after confirmation. This may extend the wait by another full delay.
- A failed retry publication leaves PENDING/nextAttemptAt committed, requeues the original delivery, and pauses jobWorker with an error log. After repairing the broker/routing/database, restart the application to resume. No new retry record is needed.
- Successful/terminal database commits and confirmed retry publications precede acknowledgments. Ack I/O errors propagate without being misclassified as work failures or scheduling another retry. COMPLETED/FAILED deliveries skip work.
- JobProcessor is a concrete class containing the simulated log statement, allowing tests to inject failures without special production payload commands.
- No new dependencies, final DLQ, transactional outbox, Redis, AWS, jitter, or automatic crash recovery were added.

Verification: ./mvnw -B clean test passed 23 tests with 0 failures/errors/skips, preserving all 13 existing tests and adding 10 tests. New coverage includes transient recovery, real 2/4-second TTL routing and exhaustion, permanent failure, early duplicates, unroutable retry publication and resumption after repair, concurrent claims, attempt limits/terminal deliveries, ack failure, broker nack, and failed confirmation futures. Hibernate added next_attempt_at; logs confirmed locking SQL. Docker Desktop and existing services were started for verification. The initial test attempt failed while services were stopped. Existing non-failing Mockito/JVM warnings remain.

### Remaining reliability gaps

- PostgreSQL and RabbitMQ are not atomic. A crash after initial job commit but before publication can still strand a PENDING job; confirms do not replace an outbox.
- Retry publish/ack uncertainty can produce duplicate messages. Database state and row locking limit duplicate work, but external side effects are not exactly-once.
- A crash or database failure after PROCESSING commits can leave that job stuck. Redelivery of PROCESSING is skipped, not automatically recovered. A future lease/recovery design is required; restarting alone does not reset such jobs.
- Classic-queue TTL dead-letter transfers are not guaranteed lossless during broker/routing failures. Confirmation of the retry publish does not confirm the later TTL transfer.
- Pausing on infrastructure errors intentionally requires operator repair and application restart; there is no automatic recovery loop.
- No terminal message archive exists: FAILED is retained in PostgreSQL and its delivery acknowledged. Malformed IDs are logged and rejected without requeue.
- Durable queues and persistent messages do not make the single-node Docker broker highly available.

Local verification: run docker compose up -d, then ./mvnw spring-boot:run. Normal submitted jobs still complete immediately through simulated work. Retry failure scenarios are exercised by ./mvnw -B test using mocked JobProcessor failures and isolated queues; tests do not add failure commands to the public API.

## Implementation and partial review checkpoint — November 24, 2026

- Reran ./mvnw -B clean test: all 23 tests passed, with 0 failures, errors, or skipped tests. The first rerun failed because PostgreSQL was unavailable; after starting the existing Compose services, the complete suite passed.
- Inspected the tracked Git diff and all four new source/test files. Reviewed retry queue TTL/routing, persisted attempt limits and nextAttemptAt, row-lock transaction boundaries, confirmation/return handling, manual ack placement, and early-delivery/retry-publication failure paths. git diff --check passed.
- This is a partial code review, not a full production reliability audit. The infrastructure-failure tests invoke the worker with mocked channels and disabled listeners; they do not prove live listener pause/requeue behavior during a broker disconnect. The confirmation-failure test completes a future exceptionally rather than exercising the five-second timeout.
- Existing known gaps remain: database/broker dual writes, stuck PROCESSING after crashes or persistence failures, possible duplicate deliveries, classic-queue TTL transfer loss, and manual restart after infrastructure repair. No final DLQ, outbox, or automatic crash recovery was added.
- No additional implementation changes were made for this checkpoint. The retry implementation, configuration, tests, and documentation are being committed with the requested message; no push is authorized.
