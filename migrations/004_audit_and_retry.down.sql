DROP INDEX IF EXISTS idx_outbox_ready;
ALTER TABLE outbox
    DROP COLUMN IF EXISTS next_attempt_at,
    DROP COLUMN IF EXISTS attempt_count;

DROP TABLE IF EXISTS rule_firings;

DROP INDEX IF EXISTS idx_event_lineage_unique;
