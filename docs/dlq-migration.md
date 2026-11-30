# DLQ setup and safe migration

The application declares the durable direct exchange queueflow.jobs.dlx, durable
queue queueflow.jobs.dlq, and a binding using routing key queueflow.jobs.
It intentionally keeps the existing main queue declaration unchanged.

RabbitMQ must also have a policy connecting the main queue to that exchange.
Without the policy, rejecting messages from the main queue discards them.
Apply it before starting the updated worker.

## Existing local broker

1. Stop the application; leave Docker containers, queues, and volumes intact.
2. Inspect current configuration:

       docker compose exec -T rabbitmq rabbitmqctl list_queues -p / name arguments policy messages
       docker compose exec -T rabbitmq rabbitmqctl list_policies -p /

3. If the main queue has no conflicting hardcoded DLX arguments and no other matching
   policy, apply this exact-queue policy:

       docker compose exec -T rabbitmq rabbitmqctl set_policy -p / --apply-to queues --priority 10 queueflow-jobs-dlq '^queueflow[.]jobs$' '{"dead-letter-exchange":"queueflow.jobs.dlx","dead-letter-routing-key":"queueflow.jobs"}'

   Do not blindly overwrite a pre-existing policy with this name. If another policy
   already matches, merge these keys into its existing definition after reviewing
   its settings. Only one regular policy applies to a queue. Hardcoded queue
   arguments take precedence over policies; review conflicts rather than deleting
   or recreating queues.

4. Start the application. Spring declares the new DLX, DLQ, and binding before
   listeners start. Inspect the exchange/binding in RabbitMQ Management or with
   list_exchanges and list_bindings. Verify the main queue shows this policy and
   the DLQ binding exists before submitting work.

No queue, message, or volume needs deletion. Reapplying an identical policy is safe.
Retry queues retain their existing default-exchange return routing and 2/4-second TTLs.
The pattern must match only the main queue, never retry queues or the DLQ.
If overriding the main queue name, adjust the policy pattern, exchange, and routing
key accordingly. The application derives .dlx and .dlq names from that base name.

## Worker behavior

Permanent and exhausted failures commit FAILED before NACK(requeue=false).
Already-FAILED deliveries are NACKed again so redelivery can reach the DLQ.
Completed duplicates are acknowledged. Transient failures below three attempts keep
using confirmed delayed publishing. Infrastructure failures retain requeue=true and
pause the listener. Restart the application after repairing infrastructure.

There is no DLQ consumer or replay. Duplicate failed messages can produce multiple
DLQ entries for one ID. Malformed IDs are also rejected and therefore dead-lettered
when the policy is installed. Numeric IDs missing from PostgreSQL are acknowledged
as before.

## Reliability limits

The database commit and broker NACK are separate operations. Redelivering a FAILED
job handles a crash between them, but classic-queue dead-letter transfer can still
lose messages during broker/routing failures. Publisher confirms cover explicit
publications, not broker-internal dead-letter transfer. A missing policy, exchange,
or binding can cause loss. Durable resources do not guarantee exactly-once delivery.

Existing outbox, stuck PROCESSING, manual infrastructure-repair, and side-effect
idempotency limitations remain. No transactional outbox or crash recovery is added.

Reference: https://www.rabbitmq.com/docs/dlx
