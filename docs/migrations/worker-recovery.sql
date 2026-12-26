-- Stop all old application instances before applying. No rows/queues/volumes are deleted.
BEGIN;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS processing_started_at timestamp(6) with time zone;
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS destination varchar(16) NOT NULL DEFAULT 'MAIN';
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS retry_attempt integer;
-- Existing initial outbox rows keep MAIN. Keep the existing UNIQUE(job_id) constraint.
UPDATE jobs SET processing_started_at = updated_at
WHERE status = 'PROCESSING' AND processing_started_at IS NULL;
COMMIT;
