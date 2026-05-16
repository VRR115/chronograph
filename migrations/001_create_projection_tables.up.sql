CREATE TABLE events (
    event_id UUID PRIMARY KEY,
    event_type TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    correlation_id TEXT,
    causation_id UUID,
    occurred_at TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL,
    jet_seq BIGINT NOT NULL,
    mirrored_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_events_entity_occurred_at
    ON events (entity_id, occurred_at);

CREATE INDEX idx_events_correlation_id
    ON events (correlation_id);

CREATE UNIQUE INDEX idx_events_jet_seq
    ON events (jet_seq);


CREATE TABLE entities (
    entity_id TEXT PRIMARY KEY,
    entity_type TEXT NOT NULL,
    version INTEGER NOT NULL,
    state JSONB NOT NULL,
    last_event_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);


CREATE TABLE relationship_types (
    name TEXT PRIMARY KEY,
    description TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO relationship_types (name, description) VALUES
    ('controls', 'Entity A governs behavior of entity B'),
    ('triggers', 'Entity A causes events on entity B'),
    ('feeds', 'Entity A is a data source for entity B'),
    ('monitors', 'Entity A observes entity B'),
    ('depends_on', 'Entity A cannot function without entity B');


CREATE TABLE edges (
    edge_id UUID PRIMARY KEY,
    from_id TEXT NOT NULL,
    to_id TEXT NOT NULL,
    relationship TEXT NOT NULL,
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ,
    payload JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT fk_edges_relationship_type
        FOREIGN KEY (relationship)
        REFERENCES relationship_types(name)
);

CREATE INDEX idx_edges_from_valid_time
    ON edges (from_id, valid_from, valid_to);

CREATE INDEX idx_edges_to_id
    ON edges (to_id);

CREATE UNIQUE INDEX idx_edges_active_unique
    ON edges (from_id, to_id, relationship)
    WHERE valid_to IS NULL;


CREATE TABLE event_lineage (
    lineage_id UUID PRIMARY KEY,
    cause_event_id UUID NOT NULL,
    effect_event_id UUID NOT NULL,
    rule_name TEXT NOT NULL,
    fired_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_event_lineage_effect_event_id
    ON event_lineage (effect_event_id);

CREATE INDEX idx_event_lineage_cause_event_id
    ON event_lineage (cause_event_id);


CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);


CREATE TABLE parked_events (
    park_id UUID PRIMARY KEY,
    event_id UUID NOT NULL,
    entity_id TEXT NOT NULL,
    expected_version INTEGER NOT NULL,
    actual_version INTEGER,
    raw_event JSONB NOT NULL,
    reason TEXT NOT NULL,
    parked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_parked_events_entity_expected_version
    ON parked_events (entity_id, expected_version);


CREATE TABLE conflict_events (
    conflict_id UUID PRIMARY KEY,
    entity_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    existing_event_id UUID NOT NULL,
    conflicting_event_id UUID NOT NULL,
    raw_event JSONB NOT NULL,
    resolution_status TEXT NOT NULL DEFAULT 'unresolved',
    resolution_notes TEXT,
    resolved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_conflict_events_entity_version
    ON conflict_events (entity_id, version);

CREATE INDEX idx_conflict_events_resolution_status
    ON conflict_events (resolution_status);


CREATE TABLE outbox (
    outbox_id UUID PRIMARY KEY,
    event_id UUID NOT NULL,
    event JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    publish_error TEXT
);

CREATE INDEX idx_outbox_unpublished
    ON outbox (published_at)
    WHERE published_at IS NULL;

CREATE INDEX idx_outbox_event_id
    ON outbox (event_id);


CREATE TABLE snapshots (
    snapshot_id UUID PRIMARY KEY,
    entity_id TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    version INTEGER NOT NULL,
    snapshot_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    state JSONB NOT NULL,
    last_event_id UUID NOT NULL,
    last_jet_seq BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_snapshots_entity_snapshot_at
    ON snapshots (entity_id, snapshot_at DESC);
