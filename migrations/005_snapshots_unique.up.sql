-- Each (entity_id, version) snapshot is unique. Replay re-creates snapshots
-- at the same versions, and ResetProjections truncates the table, so this
-- constraint is safe even across replays.
CREATE UNIQUE INDEX idx_snapshots_unique
    ON snapshots (entity_id, version);
