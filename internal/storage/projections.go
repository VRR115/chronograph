package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/udaykr117/chronograph/internal/events"
)

type ApplyStatus string

const (
	ApplyStatusApplied   ApplyStatus = "applied"
	ApplyStatusDuplicate ApplyStatus = "duplicate"
	ApplyStatusParked    ApplyStatus = "parked"
	ApplyStatusStale     ApplyStatus = "stale"
	ApplyStatusConflict  ApplyStatus = "conflict"
)

type ApplyResult struct {
	Status ApplyStatus
}

func (s *ProjectionStore) ApplyEvent(ctx context.Context, event events.Event, jetSeq uint64) (ApplyResult, error) {
	if s == nil || s.pool == nil {
		return ApplyResult{}, fmt.Errorf("projection store is not initialized")
	}
	if jetSeq == 0 {
		return ApplyResult{}, fmt.Errorf("jet_seq is required")
	}
	if err := events.Validate(event); err != nil {
		return ApplyResult{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ApplyResult{}, err
	}
	defer tx.Rollback(ctx)

	status, err := applyEventTx(ctx, tx, event, jetSeq, s.snapshotInterval)
	if err != nil {
		return ApplyResult{}, err
	}
	if status == ApplyStatusApplied {
		if err := s.runRules(ctx, tx, event); err != nil {
			return ApplyResult{}, err
		}
		if err := s.applyParkedIfReady(ctx, tx, event.EntityID, event.Version); err != nil {
			return ApplyResult{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return ApplyResult{}, fmt.Errorf("commit projection transaction: %w", err)
	}
	return ApplyResult{Status: status}, nil
}

func applyEventTx(ctx context.Context, tx pgx.Tx, event events.Event, jetSeq uint64, snapshotInterval int) (ApplyStatus, error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_events (event_id)
		VALUES ($1)
		ON CONFLICT DO NOTHING
	`, event.EventID)
	if err != nil {
		return "", fmt.Errorf("claim processed event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ApplyStatusDuplicate, nil
	}

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, event.EntityID); err != nil {
		return "", fmt.Errorf("lock entity: %w", err)
	}
	currentVersion, entityExists, err := currentEntityVersion(ctx, tx, event.EntityID)
	if err != nil {
		return "", err
	}

	expectedVersion := 1
	if entityExists {
		expectedVersion = currentVersion + 1
	}

	if entityExists && event.Version == currentVersion {
		existingEventID, hasSameVersionEvent, err := existingEventForVersion(ctx, tx, event.EntityID, event.Version, event.EventID)
		if err != nil {
			return "", err
		}
		if hasSameVersionEvent {
			if err := recordConflict(ctx, tx, event, existingEventID); err != nil {
				return "", err
			}
			if err := markEntityNeedsReview(ctx, tx, event.EntityID); err != nil {
				return "", err
			}
			return ApplyStatusConflict, nil
		}
	}

	switch {
	case event.Version > expectedVersion:
		if err := parkEvent(ctx, tx, event, jetSeq, expectedVersion, event.Version, "future_gap"); err != nil {
			return "", err
		}
		return ApplyStatusParked, nil
	case event.Version < expectedVersion:
		existingEventID, hasExistingEvent, err := existingEventForVersion(ctx, tx, event.EntityID, event.Version, event.EventID)
		if err != nil {
			return "", err
		}
		if !hasExistingEvent {
			return "", fmt.Errorf("stale event at version %d but no existing event found for entity %s", event.Version, event.EntityID)
		}
		if err := recordConflict(ctx, tx, event, existingEventID); err != nil {
			return "", err
		}
		return ApplyStatusStale, nil
	}

	if err := insertEventMirror(ctx, tx, event, jetSeq); err != nil {
		return "", err
	}
	if err := upsertEntity(ctx, tx, event); err != nil {
		return "", err
	}
	if err := writeLineageIfDerived(ctx, tx, event); err != nil {
		return "", err
	}
	if err := maybeWriteSnapshot(ctx, tx, event, jetSeq, snapshotInterval); err != nil {
		return "", err
	}
	return ApplyStatusApplied, nil
}

// maybeWriteSnapshot persists the current entity state every snapshotInterval
// versions. snapshot_at is set to the cause event's OccurredAt so replay
// produces identical snapshots to the original run. interval <= 0 disables
// snapshot writes (used by tests).
func maybeWriteSnapshot(ctx context.Context, tx pgx.Tx, event events.Event, jetSeq uint64, interval int) error {
	if interval <= 0 || event.Version%interval != 0 {
		return nil
	}
	var stateBytes []byte
	err := tx.QueryRow(ctx, `SELECT state FROM entities WHERE entity_id = $1`, event.EntityID).Scan(&stateBytes)
	if err != nil {
		return fmt.Errorf("read entity for snapshot: %w", err)
	}
	snapID, err := uuid.NewV7()
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO snapshots (
			snapshot_id, entity_id, entity_type, version,
			snapshot_at, state, last_event_id, last_jet_seq
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (entity_id, version) DO NOTHING
	`,
		snapID, event.EntityID, event.EntityType, event.Version,
		event.OccurredAt, stateBytes, event.EventID, jetSeq,
	)
	if err != nil {
		return fmt.Errorf("write snapshot: %w", err)
	}
	return nil
}

// writeLineageIfDerived records a cause→effect row when the event was produced
// by a rule (CausationID + DerivedBy both set). Writing lineage at apply time
// rather than rule-firing time keeps the row referencing the actual event_id
// that lands in the events mirror, which is what replay also rebuilds.
func writeLineageIfDerived(ctx context.Context, tx pgx.Tx, event events.Event) error {
	if event.CausationID == nil || event.DerivedBy == "" {
		return nil
	}
	lineageID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("create lineage id: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO event_lineage (lineage_id, cause_event_id, effect_event_id, rule_name)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (cause_event_id, effect_event_id, rule_name) DO NOTHING
	`, lineageID, *event.CausationID, event.EventID, event.DerivedBy)
	if err != nil {
		return fmt.Errorf("insert lineage: %w", err)
	}
	return nil
}
func (s *ProjectionStore) runRules(ctx context.Context, tx pgx.Tx, event events.Event) error {
	if s == nil || s.rules == nil {
		return nil
	}
	return s.rules.Apply(ctx, tx, event)
}

func (s *ProjectionStore) applyParkedIfReady(ctx context.Context, tx pgx.Tx, entityID string, newVersion int) error {
	expectedVersion := newVersion + 1

	var (
		parkID   uuid.UUID
		rawEvent []byte
		jetSeq   uint64
	)
	err := tx.QueryRow(ctx, `
		SELECT park_id, raw_event, jet_seq
		FROM parked_events
		WHERE entity_id = $1 AND actual_version = $2
		ORDER BY parked_at ASC
		LIMIT 1
	`, entityID, expectedVersion).Scan(&parkID, &rawEvent, &jetSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("scan parked events: %w", err)
	}

	var event events.Event
	if err := json.Unmarshal(rawEvent, &event); err != nil {
		return fmt.Errorf("unmarshal parked event: %w", err)
	}
	if event.Version != expectedVersion {
		return fmt.Errorf("parked event version mismatch: stored=%d expected=%d", event.Version, expectedVersion)
	}
	if jetSeq == 0 {
		return fmt.Errorf("parked event has no jet_seq for entity %s version %d", entityID, expectedVersion)
	}

	if _, err := tx.Exec(ctx, `DELETE FROM parked_events WHERE park_id = $1`, parkID); err != nil {
		return fmt.Errorf("delete parked event: %w", err)
	}
	if err := insertEventMirror(ctx, tx, event, jetSeq); err != nil {
		return fmt.Errorf("apply parked event mirror: %w", err)
	}
	if err := upsertEntity(ctx, tx, event); err != nil {
		return fmt.Errorf("apply parked entity: %w", err)
	}
	if err := writeLineageIfDerived(ctx, tx, event); err != nil {
		return fmt.Errorf("apply parked lineage: %w", err)
	}
	if err := maybeWriteSnapshot(ctx, tx, event, jetSeq, s.snapshotInterval); err != nil {
		return fmt.Errorf("apply parked snapshot: %w", err)
	}
	if err := s.runRules(ctx, tx, event); err != nil {
		return fmt.Errorf("apply parked rules: %w", err)
	}

	return s.applyParkedIfReady(ctx, tx, entityID, expectedVersion)
}

func currentEntityVersion(ctx context.Context, tx pgx.Tx, entityID string) (int, bool, error) {
	var version int
	err := tx.QueryRow(ctx, `
		SELECT version
		FROM entities
		WHERE entity_id = $1
		FOR UPDATE
	`, entityID).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read current entity version: %w", err)
	}
	return version, true, nil
}

func existingEventForVersion(ctx context.Context, tx pgx.Tx, entityID string, version int, eventID uuid.UUID) (uuid.UUID, bool, error) {
	var existingEventID uuid.UUID
	err := tx.QueryRow(ctx, `
		SELECT event_id
		FROM events
		WHERE entity_id = $1
			AND version = $2
			AND event_id <> $3
		LIMIT 1
	`, entityID, version, eventID).Scan(&existingEventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("check same-version conflict: %w", err)
	}
	return existingEventID, true, nil
}

func insertEventMirror(ctx context.Context, tx pgx.Tx, event events.Event, jetSeq uint64) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO events (
			event_id,
			event_type,
			entity_type,
			entity_id,
			version,
			correlation_id,
			causation_id,
			occurred_at,
			payload,
			jet_seq
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
	`, event.EventID,
		event.EventType,
		event.EntityType,
		event.EntityID,
		event.Version,
		event.CorrelationID,
		event.CausationID,
		event.OccurredAt,
		event.Payload,
		jetSeq,
	)
	if err != nil {
		return fmt.Errorf("insert event mirror: %w", err)
	}
	return nil
}

func upsertEntity(ctx context.Context, tx pgx.Tx, event events.Event) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO entities (
			entity_id,
			entity_type,
			version,
			state,
			last_event_id
		)
		VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (entity_id)
		DO UPDATE SET
			entity_type = EXCLUDED.entity_type,
			version = EXCLUDED.version,
			state = entities.state || EXCLUDED.state,
			last_event_id = EXCLUDED.last_event_id,
			updated_at = now()
	`, event.EntityID,
		event.EntityType,
		event.Version,
		event.Payload,
		event.EventID,
	)
	if err != nil {
		return fmt.Errorf("upsert entity projection: %w", err)
	}
	return nil
}

func parkEvent(ctx context.Context, tx pgx.Tx, event events.Event, jetSeq uint64, expectedVersion int, actualVersion int, reason string) error {
	rawEvent, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal parked event: %w", err)
	}
	parkID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("create park id: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO parked_events (
			park_id,
			event_id,
			entity_id,
			expected_version,
			actual_version,
			raw_event,
			reason,
			jet_seq
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
	`, parkID,
		event.EventID,
		event.EntityID,
		expectedVersion,
		actualVersion,
		rawEvent,
		reason,
		jetSeq,
	)
	if err != nil {
		return fmt.Errorf("park event: %w", err)
	}
	return nil
}

func recordConflict(ctx context.Context, tx pgx.Tx, event events.Event, existingEventID uuid.UUID) error {
	rawEvent, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal conflicting event: %w", err)
	}
	conflictID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("create conflict id: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO conflict_events (
			conflict_id,
			entity_id,
			version,
			existing_event_id,
			conflicting_event_id,
			raw_event
		)
		VALUES ($1,$2,$3,$4,$5,$6)
	`, conflictID,
		event.EntityID,
		event.Version,
		existingEventID,
		event.EventID,
		rawEvent,
	)
	if err != nil {
		return fmt.Errorf("record conflict: %w", err)
	}

	return nil
}

func markEntityNeedsReview(ctx context.Context, tx pgx.Tx, entityID string) error {
	_, err := tx.Exec(ctx, `
		UPDATE entities
		SET state = jsonb_set(state, '{needs_review}', 'true'::jsonb, true),
			updated_at = now()
		WHERE entity_id = $1
	`, entityID)
	if err != nil {
		return fmt.Errorf("mark entity needs review: %w", err)
	}
	return nil
}

func (s *ProjectionStore) ResetProjections(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return fmt.Errorf("projection store is not initialized")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin reset transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, `
        TRUNCATE rule_firings, snapshots, outbox, conflict_events, parked_events,
            processed_events, event_lineage, edges, entities, events;
    `)
	if err != nil {
		return fmt.Errorf("truncate projections: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit reset transaction: %w", err)
	}

	return nil
}
