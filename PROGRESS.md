# QueueFlow progress

Last updated: December 26, 2026.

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

Not yet implemented: full external side-effect idempotency; custom metrics; frontend; CI; application containerization.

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
5. [ ] Complete reliability: retries/backoff, locked claims, and final DLQ verified; full side-effect idempotency remains deferred.
6. [x] Implement the transactional outbox for initial job submissions.
7. [ ] Add monitoring and automated tests (test important behavior throughout development).
8. [ ] Build the React and TypeScript dashboard.
9. [ ] Containerize application services.
10. [ ] Configure GitHub Actions.
11. [ ] Complete README and architecture documentation.
12. [ ] Consider optional AWS deployment after the core MVP.

Next feature: agree the next scope before implementation; ordinary retry outbox support and full external side-effect idempotency remain deferred.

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

## DLQ support — verified November 29, 2026

- RabbitConfig now declares a durable direct exchange queueflow.jobs.dlx, durable queue queueflow.jobs.dlq, and a binding keyed by queueflow.jobs. Names follow the configurable main-queue base name for isolated test environments.
- The main queue declaration remains unchanged. Dead-letter routing is configured through an exact-name broker policy, avoiding incompatible redeclaration arguments and PRECONDITION_FAILED.
- Inspected existing queue arguments and policies: no conflicting DLX arguments or policies were present. Applied queueflow-jobs-dlq to only the existing queueflow.jobs queue and verified its policy plus the DLX-to-DLQ binding. Existing queues, messages, and Docker volumes were not deleted. Test cleanup affects only newly created UUID-named fixtures.
- Permanent failures and exhausted attempts commit FAILED before basicNack(requeue=false). Already-FAILED redeliveries are also NACKed, covering a lost NACK/crash after FAILED commits. Successful/completed duplicates are acknowledged normally.
- Existing 2/4-second retry queues, publisher confirms/returns, pessimistic locking, submission idempotency, and infrastructure-error requeue/pause handling remain unchanged. JobProducer required no changes.
- Added docs/dlq-migration.md with safe policy installation, conflict checks, operation notes, and limitations. New/fresh brokers require this policy before workers process jobs; the application does not install broker policies automatically.
- Updated two existing terminal-outcome test assertions from ACK to NACK, retaining all 23 existing tests. Added six real-broker DLQ tests for success/completed duplicates, permanent failure, retry exhaustion, already-failed delivery, persisted attempt limit, and failed-NACK redelivery. Tests use fresh isolated queues with DLX arguments rather than modifying existing queues; policy-based migration was separately verified on the local broker.
- Verification: ./mvnw -B clean test passed all 29 tests with 0 failures/errors/skips. Initial new-test fixture declaration and publish-synchronization issues were corrected before the final passing run. git diff --check passed. Existing non-failing JVM/Mockito warnings remain.
- No DLQ consumer/replay, transactional outbox, crash recovery, dependencies, commits, or pushes were added.

Remaining limitations: policy/DLX/binding must exist before rejecting messages; classic-queue dead-letter transfers are not guaranteed lossless and are not covered by producer confirms. Database commit and broker acknowledgment remain separate. Duplicate failed messages can create duplicate DLQ entries. Existing stuck PROCESSING, dual-write, external side-effect idempotency, and manual infrastructure-repair limitations remain. Numeric IDs missing from PostgreSQL still acknowledge as before; malformed ID text is rejected and now routes to the DLQ when policy-enabled. Earlier milestone notes about terminal messages being acknowledged are historical and superseded by this section.

## GitHub preparation and DLQ review — November 29, 2026

- Full automated verification passed: 29 tests, 0 failures/errors/skips.
- Targeted reliability verification passed: JobDlqTests and JobRetryTests, 14 tests, 0 failures/errors/skips.
- Developer-reported live verification: job #195 reached COMPLETED with one attempt; an identical duplicate submission returned HTTP 200 with the same job ID.
- DLQ code review completed for this change: reviewed durable topology, policy-based migration and valid policy JSON, FAILED commit before terminal NACK, failed-message redelivery, successful duplicate ACKs, unchanged retry/infrastructure handling, and isolated broker tests. This review does not remove the documented production reliability gaps.
- Inspected tracked and new files and checked for unintended changes. The commit contains only DLQ configuration/worker changes, related tests, migration documentation, and this progress update. Whitespace checks passed.
- Preparing the local commit with message: feat: implement dead letter queue for failed jobs. Origin will be fetched and compared afterward; no push, merge, rebase, or force-push is authorized.

## Milestone 6 transactional outbox — verified December 23, 2026

- Added OutboxEvent with identity ID, unique job ID, published flag, createdAt callback, and nullable publishedAt. OutboxRepository reads unpublished events ordered by ID in bounded pages.
- JobService saves the new job and its outbox event in the same existing independent PostgreSQL transaction. Either both commit or both roll back. Identical/conflicting duplicates preserve existing HTTP behavior and do not add events; unique job IDs provide an additional database safeguard.
- Removed the initial AFTER_COMMIT event listener. JobProducer.publish now accepts a job ID directly and retains its existing persistent messages, mandatory routing, and correlated confirmation checks. Retry publishing is unchanged.
- OutboxPublisher polls with Spring @Scheduled (default one-second fixed delay), reading at most 50 events. Each publication/mark runs in a separate transaction. The row is marked published only after confirmed, routed publication. Failed sends or failed marks leave it unpublished for the next poll.
- OutboxSchedulingConfig enables scheduling by default; tests disable it with queueflow.outbox.scheduling.enabled=false and invoke polls explicitly. Existing messaging tests now invoke the outbox rather than expecting immediate after-commit sends. API tests clean up their own events alongside their jobs.
- Added docs/outbox.md explaining settings, transaction choices, eventual publication, deployment limits, retention, and unchanged retry/DLQ requirements.
- Verification: ./mvnw -B clean test passed all 37 tests with 0 failures/errors/skips (29 existing tests plus 8 outbox tests). Coverage includes atomic creation, rollback after an actual outbox insert, explicit transaction rollback, duplicate/conflicting submissions, confirmed publication, failed-send recovery, bounded repository queries, and a failed database mark causing duplicate publication that does not repeat completed worker work.
- Direct psql inspection confirmed outbox_events columns, identity ID, unique job_id, nullable published_at, and index on (published,id). git diff --check passed.
- Docker Desktop/services were initially stopped; they were started for verification. Repository-proxy fault-injection issues in two new tests were corrected before the final passing full run. Existing non-failing Java/Mockito warnings remain.
- No dependencies, Kafka/CDC, Redis, microservices, commits, or pushes added.

Limits and trade-offs:
- Assume exactly one scheduled publisher instance. Multiple instances or concurrent manual polls can publish the same event; there is no distributed claim.
- A broker acceptance followed by a crash/database failure before marking published causes republication. Worker state checks and locking remain essential; external effects are not exactly-once.
- A transaction stays open during each bounded confirmation wait. Slow/failed events in the oldest batch can delay newer ones. Published events are retained without pruning.
- Only new initial submissions use the outbox; existing stranded jobs are not automatically backfilled. API submission no longer depends on broker availability, but publication is eventual.
- Retry publishing still has its existing database/broker crash windows. Stuck PROCESSING recovery, broker-internal TTL/DLQ transfer loss, side-effect idempotency, and manual infrastructure repair remain unchanged.
- Earlier milestone statements about the initial-submission dual-write gap and absent outbox are historical and superseded by this section.

## Milestone 6 live verification and finalization — December 23, 2026

- Normal submission returned HTTP 202 for job 317; outbox event 28 initially had published=false and no publishedAt. The scheduled publisher marked it published at 2026-12-23 20:37:04.748662 UTC, and the worker completed the job in one attempt.
- Identical resubmission returned HTTP 200 and job ID 317; PostgreSQL confirmed exactly one outbox event.
- Safely stopped only RabbitMQ with queues idle. PostgreSQL remained running. Outage submission returned HTTP 202 for job 318 and persisted outbox event 29 as unpublished with null publishedAt; job stayed PENDING with zero attempts.
- Publisher logs confirmed failed polls retained event 29. After RabbitMQ restart, event 29 became published at 2026-12-23 20:38:42.842026 UTC and job 318 reached COMPLETED with one attempt, without restarting the application.
- All services were restored and application health returned HTTP 200 with database and RabbitMQ UP. Schema constraints and index were confirmed. docs/outbox.md includes the live evidence.
- Remaining limits: one scheduled publisher instance; duplicate publication after broker acceptance but before a committed mark; no exactly-once external effects; bounded confirmation waits hold database transactions; older failures can delay later batches; no published-row pruning or old-job backfill; retry-publication crash windows, classic-queue dead-letter transfer loss, and stuck PROCESSING recovery remain unchanged.

Finalization checks: the final ./mvnw -B clean test run passed all 37 tests with
0 failures, errors, or skipped tests. Reviewed the complete tracked/untracked
milestone changes and checked credential patterns, temporary/binary candidates,
and whitespace; no secrets, temporary files, or unrelated changes were found.
Preserved origin's newer README-only commit with a fast-forward before creating
the milestone commit. The live application was stopped during integration testing
to prevent its scheduler from consuming test fixtures.

## Worker timeout recovery — verified December 26, 2026

- Job now persists processingStartedAt when claimed. The configurable timeout defaults to 60 seconds; JobRecoveryService scans up to 50 expired PROCESSING candidates every 5 seconds.
- Every candidate is independently locked and its deadline/status rechecked inside a transaction. Counts remain unchanged during recovery: attempts 1/2 return to PENDING with nextAttemptAt and a 2s/4s retry dispatch; attempt 3 becomes FAILED with a DLQ dispatch.
- Existing attemptCount is the fencing token. Completion locks the row and verifies PROCESSING plus the same attempt, then checks expiry. Stale workers cannot commit results or publish extra ordinary retries.
- An expired worker finishing before a scan performs recovery in its own completion transaction and ACKs only after a replacement dispatch commits. If recovery already ran, it preserves that durable replacement/newer result and ACKs its old delivery. Failed persistence rolls back and retains the existing infrastructure NACK/requeue/pause path.
- Kept UNIQUE(job_id). OutboxEvent is now a reusable MAIN/RETRY/DLQ dispatch record with a retry-attempt snapshot. Recovery locks and rearms an existing row or safely creates one for a legacy job, atomically with the job update.
- Publication locks and reloads the outbox row before send/mark, preventing an in-flight old mark from erasing a recovery rearm. Lock ordering is job then outbox; publishers acquire only outbox locks. Existing confirmed publishing and ordinary retry/DLQ handling are preserved.
- Recovery DLQ delivery uses confirmed, mandatory publication to the existing DLX because the scanner has no original delivery to NACK. No DLQ consumer/replay was added.
- Added docs/worker-recovery.md and docs/migrations/worker-recovery.sql. Stop old workers before rollout; add processing_started_at, destination (MAIN default), and retry_attempt; retain UNIQUE(job_id); backfill legacy PROCESSING timestamps from updated_at. A runtime fallback covers older null timestamps. SQL migration is supplied for review; local ddl-auto=update added the columns during testing.
- Verification: final ./mvnw -B clean test in the repository passed 54 tests, 0 failures/errors/skips (37 existing plus 17 new recovery tests). Coverage includes timestamp lifecycle, timeout boundary/rechecks, both retry delays, exhaustion/DLQ, legacy missing outbox/null start time, expired completion before scan, already-recovered late completion, expired redelivery, stale success/failure, recovery rollback/requeue, failed-publication recovery, concurrent scans, published-row rearming, and publisher/recovery lock races.
- An earlier build lost class files during compilation; an isolated source-snapshot run passed 51 tests before the last three cases were added. The final repository build with all 54 tests passed. git diff --check passed; no new dependencies, commits, or pushes.
- Remaining risks: a slow timed-out worker can still perform duplicate external effects; fencing protects database results, not remote effects. There are no heartbeats/cancellation/exactly-once guarantees. Clock skew/jumps and timeout tuning matter. Publisher confirmation waits hold locks and can delay recovery; classic-queue TTL/NACK DLQ transfers retain loss windows. Ordinary retries still have their previous crash windows. Single-publisher deployment, manual infrastructure-listener restart, and no pruning/publication history remain limitations. Earlier notes describing crash recovery as absent are historical.

## Live worker recovery — December 26, 2026

- Created only isolated job 500 with identifier live-recovery-20261226-f461c4c0:
  PROCESSING, attemptCount=1, processingStartedAt two minutes old, and no outbox.
  No existing PROCESSING jobs, unpublished events, or queued work were present.
- The scheduled JobRecoveryService logged recovery to PENDING at 15:44:50 ET.
  It created outbox 113 with destination RETRY and retryAttempt=1.
- Event 113 became published at 2026-12-26 20:44:50.769090 UTC. The worker logged
  execution at 15:44:52.801 ET, consistent with the two-second retry queue.
- Job 500 reached COMPLETED with attemptCount=2 at 20:44:52.806354 UTC;
  processingStartedAt and nextAttemptAt were cleared. GET returned HTTP 200.
  Health returned HTTP 200 with PostgreSQL and RabbitMQ UP.
- No existing jobs/code were modified by that verification; no queues, messages,
  or volumes were deleted. The isolated test job remains available for inspection.
- Startup exposed a nonfatal Hibernate schema-update warning: destination used a
  columnDefinition containing both varchar(16) and DEFAULT MAIN, which Hibernate
  copied into invalid ALTER COLUMN TYPE SQL. Fixed only that mapping by using
  @Column(length=16) and a separate @ColumnDefault. The existing SQL migration,
  default MAIN, database records, and recovery behavior are preserved.

Schema-warning fix verification: ./mvnw -B clean test passed all 54 tests with zero
failures, errors, or skips. A normal application restart completed without the
Hibernate DDL/schema-update warning or startup errors. Health returned HTTP 200
with db/rabbit UP. The destination column remains NOT NULL varchar(16) with
database default MAIN. Before/after row fingerprints matched for all existing
jobs and outbox records; job 500 remains COMPLETED with two attempts. Migration
SQL is unchanged. No recovery logic changes, commits, or pushes were made for
this fix.
