# Worker timeout recovery

The demo processing timeout is 60 seconds. Set JOB_PROCESSING_TIMEOUT_SECONDS
(or queueflow.recovery.processing-timeout-seconds) to a positive number of seconds.
The scanner runs every 5000 ms by default, controlled by JOB_RECOVERY_POLL_DELAY_MS
(or queueflow.recovery.poll-delay-ms). It selects at most 50 candidates per scan.

On claim, the worker persists processingStartedAt and increments attemptCount under
the existing job row lock. This attempt number is the worker's fencing token.
On completion it locks the row again: status must still be PROCESSING and the
attempt number must match. Expired attempts cannot commit success, failure, or
ordinary retry results, even if the scanner has not run yet.

## Recovery and acknowledgment

JobRecoveryService locks each candidate in its own transaction and rechecks the
deadline. An attempt that started at least timeout-seconds ago is expired.
The query and locked check use updatedAt only as a fallback for old PROCESSING
rows without processingStartedAt.

For attempts 1 and 2, recovery commits PENDING, clears processingStartedAt, sets
nextAttemptAt, and rearms an outbox row for the existing 2s or 4s retry queue.
Recovery does not increment attemptCount; the next worker claim does.
At three attempts, recovery commits FAILED and rearms the outbox for confirmed
publication to the existing DLX/DLQ. The original job ID is preserved.

If a slow worker finishes before the scanner, its completion transaction performs
that same recovery first. It ACKs only after the replacement dispatch is durable.
If recovery already ran, an old worker ignores its result and ACKs its old delivery:
the replacement outbox is already committed, or newer work already owns the job.
A failure saving recovery rolls back the job and outbox changes; the existing
infrastructure-error path requeues the original message and pauses consumption.

Expired PROCESSING redeliveries also arrange durable recovery before ACK. Fresh
PROCESSING duplicates remain ACKed; timeout recovery covers a later worker crash.

## Reusing the outbox

UNIQUE(job_id) is retained. The outbox is now a reusable dispatch record, not an
immutable publication history. It stores MAIN/RETRY/DLQ and a retry-attempt snapshot.
Initial submissions still create one MAIN row. Rearming keeps the row ID/createdAt
and resets published/publishedAt. Old jobs with no outbox get a new row.

Recovery holds the job lock, then obtains the outbox lock. Publication locks and
reloads only the outbox row before sending and marking it. That prevents a previous
publication's mark from erasing a recovery rearm. The fixed lock order avoids a
job/outbox lock cycle. A publisher can still send the same message twice after a
crash between broker acceptance and database commit.

Recovery uses existing persistent messages, routing verification, publisher confirms,
and TTL retry queues. Exhausted recovery publishes directly to the DLX because a
scanner has no original RabbitMQ delivery to NACK. Ordinary worker retry publication
and ordinary terminal NACK-to-DLQ handling remain unchanged.

## Migration

1. Stop all old application instances/workers. They do not fence completion results.
2. Back up the local database, then review/apply docs/migrations/worker-recovery.sql.
   It adds processing_started_at, destination with MAIN default, and retry_attempt,
   and backfills timestamps only for old PROCESSING jobs. No uniqueness constraints
   are removed. Local ddl-auto=update also adds the columns; the fallback handles
   rows not explicitly backfilled.
3. Start the new application. Ensure the existing DLX, binding and retry queues exist
   (see dlq-migration.md). Recovery is allowed to select already-expired legacy rows.
4. Keep exactly one scheduled publisher as documented in outbox.md.

Existing queueflow.outbox.scheduling.enabled=false disables shared scheduling,
including recovery, for integration tests. Explicit service methods remain callable.

## Remaining risks

A timeout is not proof of death. A slow worker can continue executing while a newer
attempt runs. Fencing prevents stale database results; it cannot cancel a remote
request or undo an email/payment. External effects must use their own idempotency
keys. There are no heartbeats, cancellation, or exactly-once guarantees.

Application clocks determine deadlines; clock jumps/skew and too-small timeouts can
cause premature recovery. Detection takes the timeout plus scan/publish/backoff
delays. Backoff is a minimum: late polls or early duplicates can extend it.

The publisher holds its outbox lock during a bounded confirmation wait; recovery of
that row can wait. Broker outages retain unpublished records for future polls.
An infrastructure-paused worker listener still requires repair/restart. Ordinary
retry publication retains its pre-existing crash windows; classic-queue TTL and
NACK dead-letter transfers can lose messages during broker failures.

DLQ recovery publication can be duplicated by a crash or an additional terminal
delivery; the DLQ has no consumer/replay. Published dispatch history is overwritten
on rearm. Retention/pruning and multi-instance publisher claiming remain deferred.
