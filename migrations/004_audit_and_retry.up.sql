-- Prevent duplicate lineage rows for the same (cause, effect, rule) triple.
CREATE UNIQUE INDEX idx_event_lineage_unique
    ON event_lineage (cause_event_id, effect_event_id, rule_name);


-- rule_firings audits every rule match (Assert-only and Close-only rules too,
-- which event_lineage cannot capture). The state hash treats these rows as
-- part of the projection state.
CREATE TABLE rule_firings (
    firing_id       UUID PRIMARY KEY,
    rule_name       TEXT NOT NULL,
    cause_event_id  UUID NOT NULL,
    cause_entity_id TEXT NOT NULL,
    fired_at        TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_rule_firings_entity ON rule_firings (cause_entity_id);
CREATE INDEX idx_rule_firings_name   ON rule_firings (rule_name);

CREATE UNIQUE INDEX idx_rule_firings_unique
    ON rule_firings (cause_event_id, rule_name);


-- Outbox gains backoff state so persistently-failing rows don't get retried
-- 5× per second. attempt_count caps total tries; next_attempt_at gates when
-- a row becomes eligible again. NULL next_attempt_at means "now".
ALTER TABLE outbox
    ADD COLUMN attempt_count   INTEGER     NOT NULL DEFAULT 0,
    ADD COLUMN next_attempt_at TIMESTAMPTZ;

CREATE INDEX idx_outbox_ready
    ON outbox (next_attempt_at)
    WHERE published_at IS NULL;
