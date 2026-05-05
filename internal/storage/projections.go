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

	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_events (event_id)
		VALUES ($1)
		ON CONFLICT DO NOTHING
	`, event.EventID)
	if err != nil {
		return ApplyResult{}, fmt.Errorf("claim processed event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return commitApplyResult(ctx, tx, ApplyStatusDuplicate)
	}

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, event.EntityID); err != nil {
		return ApplyResult{}, fmt.Errorf("lock entity: %w", err)
	}
	currentVersion, entityExists, err := currentEntityVersion(ctx, tx, event.EntityID)
	if err != nil {
		return ApplyResult{}, err
	}

	expectedVersion := 1
	if entityExists {
		expectedVersion = currentVersion + 1
	}

	if entityExists && event.Version == currentVersion {
		existingEventID, hasSameVersionEvent, err := existingEventForVersion(ctx, tx, event.EntityID, event.Version, event.EventID)
		if err != nil {
			return ApplyResult{}, err
		}

		if hasSameVersionEvent {
			if err := recordConflict(ctx, tx, event, existingEventID); err != nil {
				return ApplyResult{}, err
			}
			if err := markEntityNeedsReview(ctx, tx, event.EntityID); err != nil {
				return ApplyResult{}, err
			}
			return commitApplyResult(ctx, tx, ApplyStatusConflict)
		}
	}

	switch {
	case event.Version > expectedVersion:
		if err := parkEvent(ctx, tx, event, expectedVersion, event.Version, "future_version"); err != nil {
			return ApplyResult{}, err
		}
		return commitApplyResult(ctx, tx, ApplyStatusParked)
	case event.Version < expectedVersion:
		if err := parkEvent(ctx, tx, event, expectedVersion, event.Version, "stale_event"); err != nil {
			return ApplyResult{}, err
		}
		return commitApplyResult(ctx, tx, ApplyStatusStale)
	}

	if err := insertEventMirror(ctx, tx, event, jetSeq); err != nil {
		return ApplyResult{}, err
	}
	if err := upsertEntity(ctx, tx, event); err != nil {
		return ApplyResult{}, err
	}

	return commitApplyResult(ctx, tx, ApplyStatusApplied)
}

func commitApplyResult(ctx context.Context, tx pgx.Tx, status ApplyStatus) (ApplyResult, error) {
	if err := tx.Commit(ctx); err != nil {
		return ApplyResult{}, fmt.Errorf("commit projection transaction: %w", err)
	}
	return ApplyResult{Status: status}, nil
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
			state = EXCLUDED.state,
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

func parkEvent(ctx context.Context, tx pgx.Tx, event events.Event, expectedVersion int, actualVersion int, reason string) error {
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
			reason
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7)
	`, parkID,
		event.EventID,
		event.EntityID,
		expectedVersion,
		actualVersion,
		rawEvent,
		reason,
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
