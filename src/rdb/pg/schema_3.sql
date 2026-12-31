-- spater Postgres schema, version 3.
-- Per-key task serialization (queued state) and trailing-edge coalescing.

ALTER TABLE pyasynq_tasks DROP CONSTRAINT IF EXISTS pyasynq_tasks_state_check;
ALTER TABLE pyasynq_tasks ADD CONSTRAINT pyasynq_tasks_state_check CHECK (
    state IN ('pending', 'active', 'scheduled', 'retry', 'archived', 'completed', 'aggregating', 'queued')
) NOT VALID;
ALTER TABLE pyasynq_tasks VALIDATE CONSTRAINT pyasynq_tasks_state_check;

ALTER TABLE pyasynq_tasks
    ADD COLUMN IF NOT EXISTS concurrency_key text,
    ADD COLUMN IF NOT EXISTS queued_at timestamptz,
    ADD COLUMN IF NOT EXISTS coalescable boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS coalesced_count integer NOT NULL DEFAULT 0;

CREATE UNIQUE INDEX IF NOT EXISTS pyasynq_tasks_active_key
    ON pyasynq_tasks (concurrency_key)
    WHERE concurrency_key IS NOT NULL AND state IN ('pending', 'active', 'retry');

CREATE INDEX IF NOT EXISTS pyasynq_tasks_queued_key
    ON pyasynq_tasks (concurrency_key, queued_at, id)
    WHERE concurrency_key IS NOT NULL AND state = 'queued';

CREATE INDEX IF NOT EXISTS pyasynq_tasks_concurrency_key
    ON pyasynq_tasks (concurrency_key, queued_at, id)
    WHERE concurrency_key IS NOT NULL;
