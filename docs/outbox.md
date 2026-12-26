# Transactional outbox

New job submission writes the job and an unpublished outbox event in the same
PostgreSQL transaction. If either insert fails, both roll back. Identical duplicate
submissions return the existing job without inserting another event.

OutboxEvent stores its own ID, a unique job ID, a published flag, createdAt, and
nullable publishedAt. It stores an ID rather than serializing the job payload. Recovery now adds a
destination (MAIN/RETRY/DLQ) and retry-attempt snapshot; the unique job_id stays. Hibernate creates outbox_events with an unpublished-event index
under the existing local ddl-auto=update configuration.

OutboxPublisher polls every second by default and retrieves at most 50 unpublished
events ordered by ID. Each row has an independent transaction and is reloaded under a pessimistic lock. JobProducer sends
the persistent job ID and waits for broker confirmation and mandatory routing
verification. Only then is the event marked published. A send or database failure
rolls back that event's mark; a later poll tries again.

Settings:
- queueflow.outbox.poll-delay-ms: delay after a poll completes; default 1000.
- queueflow.outbox.scheduling.enabled: default true. Tests set false and invoke
  publishPending explicitly for deterministic assertions.

The endpoint still returns 202 for a new job and 200 for an identical duplicate.
Delivery is now eventual: HTTP submission succeeds during a broker outage as long
as PostgreSQL is available. Background logs report publishing failures. Existing
worker claims, duplicate handling, retries, and DLQ behavior remain unchanged.
The RabbitMQ policy from dlq-migration.md is still required.

## Limits

Run only one scheduled publisher instance. Multiple application instances/manual
polls can publish the same row; no distributed publisher claim is implemented.

A crash after RabbitMQ accepts the message but before the outbox transaction commits
can cause republication. This is at-least-once publication behavior, not exactly-once
processing. Existing worker state checks and row locking protect completed work;
external side effects still need their own idempotency.

The database transaction stays open during the bounded broker-confirmation wait.
A batch can take up to roughly 50 times the confirmation timeout when the broker
is unhealthy. Repeated failures in the oldest batch can delay newer events.
Published events are retained; no pruning or archival is included.

Initial submissions and timeout recovery use the outbox. Ordinary worker retries still use their existing
database-update/publish/NACK sequence, including its crash windows. Classic-queue
dead-letter transfers can lose messages during broker failures. Stuck PROCESSING
jobs are now recovered by the processing-timeout scanner; see worker-recovery.md.

Initial dispatches for existing jobs are not automatically backfilled. Previously stranded PENDING jobs
need a separate reviewed repair. Expired PROCESSING jobs can get a new recovery
outbox row if they have none.

Tests use real PostgreSQL/RabbitMQ with isolated queues and disable scheduled polls.
Publishing tests restrict the polled fixtures to their own events, and delete only
their own rows/resources.

## Live verification — December 23, 2026

PostgreSQL and RabbitMQ were started using the existing Docker Compose containers.
The application started with scheduling enabled; /actuator/health returned HTTP 200
with db and rabbit UP. Schema inspection confirmed outbox_events, the primary key,
unique job_id constraint, nullable published_at, and (published,id) index.

| Check | Job | Outbox event | Result |
| --- | --- | --- | --- |
| Normal submission | 317 | 28 | HTTP 202; initially PENDING, attemptCount 0, published false |
| Scheduled publication | 317 | 28 | Published at 2026-12-23 20:37:04.748662 UTC; COMPLETED with one attempt |
| Identical duplicate | 317 | 28 | HTTP 200, same job ID; exactly one outbox event |
| Submission while RabbitMQ stopped | 318 | 29 | HTTP 202; PostgreSQL persisted PENDING, attemptCount 0, published false and null published_at |
| Recovery after RabbitMQ restart | 318 | 29 | Published at 2026-12-23 20:38:42.842026 UTC; COMPLETED with one attempt |

Before the outage, broker queues were idle. Only RabbitMQ was stopped; PostgreSQL
remained available. Publisher logs recorded event 29 remaining unpublished across
failed polls. After RabbitMQ restarted, publication and processing resumed without
restarting the application. Final health returned HTTP 200, db/rabbit UP, and both
containers were running. No queues, messages, containers, or volumes were deleted.

This verifies initial-submission outage recovery in the local environment. It does
not prove crash safety for every timing window or remove the limits documented above.

Final automated verification on December 23, 2026: ./mvnw -B clean test passed all
37 tests with zero failures, errors, or skips. The eight outbox tests cover atomic
creation, rollback, duplicate submissions, confirmed publication, failed-publication
recovery, bounded reads, and duplicate delivery after a failed database mark.

## Recovery extension

The one-row-per-job record is reusable. Timeout recovery atomically updates the job
and rearms the locked outbox row, clearing published/publishedAt while retaining
its ID/createdAt. Publishers lock and reload the row so an older send cannot erase
the rearm. Older jobs without a record receive one under the job lock.

See worker-recovery.md and migrations/worker-recovery.sql for configuration,
attempt fencing, safe rollout, and migration details. The single-publisher and
duplicate-publication limitations above still apply.
