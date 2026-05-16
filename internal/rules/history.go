package rules

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/udaykr117/chronograph/internal/events"
)

// History gives rules read-only access to entity state, recent events, and
// existing edges, all from within the projection transaction so reads see the
// just-applied cause event.
type History struct {
	tx pgx.Tx
}

func NewHistory(tx pgx.Tx) *History {
	return &History{tx: tx}
}

type Entity struct {
	ID      string
	Type    string
	Version int
	State   map[string]any
}

// Entity returns the entity by id, or nil if not found.
func (h *History) Entity(ctx context.Context, entityID string) (*Entity, error) {
	var ent Entity
	var stateBytes []byte
	err := h.tx.QueryRow(ctx, `
		SELECT entity_id, entity_type, version, state
		FROM entities
		WHERE entity_id = $1
	`, entityID).Scan(&ent.ID, &ent.Type, &ent.Version, &stateBytes)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query entity: %w", err)
	}
	if err := json.Unmarshal(stateBytes, &ent.State); err != nil {
		return nil, fmt.Errorf("decode entity state: %w", err)
	}
	return &ent, nil
}

// RecentEvents returns up to limit events of the given type for an entity,
// most recent first.
func (h *History) RecentEvents(ctx context.Context, entityID, eventType string, limit int) ([]events.Event, error) {
	rows, err := h.tx.Query(ctx, `
		SELECT event_id, event_type, entity_type, entity_id, version,
		       correlation_id, causation_id, occurred_at, payload
		FROM events
		WHERE entity_id = $1 AND event_type = $2
		ORDER BY occurred_at DESC, version DESC
		LIMIT $3
	`, entityID, eventType, limit)
	if err != nil {
		return nil, fmt.Errorf("query recent events: %w", err)
	}
	defer rows.Close()

	var out []events.Event
	for rows.Next() {
		var ev events.Event
		var corr *string
		if err := rows.Scan(
			&ev.EventID, &ev.EventType, &ev.EntityType, &ev.EntityID, &ev.Version,
			&corr, &ev.CausationID, &ev.OccurredAt, &ev.Payload,
		); err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		if corr != nil {
			ev.CorrelationID = *corr
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// Dependents returns from_id of active edges pointing at entityID with the
// given relationship label.
func (h *History) Dependents(ctx context.Context, entityID, relationship string) ([]string, error) {
	rows, err := h.tx.Query(ctx, `
		SELECT from_id
		FROM edges
		WHERE to_id = $1 AND relationship = $2 AND valid_to IS NULL
		ORDER BY from_id
	`, entityID, relationship)
	if err != nil {
		return nil, fmt.Errorf("query dependents: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// Outgoing returns to_id of active edges leaving entityID with the given
// relationship label.
func (h *History) Outgoing(ctx context.Context, entityID, relationship string) ([]string, error) {
	rows, err := h.tx.Query(ctx, `
		SELECT to_id
		FROM edges
		WHERE from_id = $1 AND relationship = $2 AND valid_to IS NULL
		ORDER BY to_id
	`, entityID, relationship)
	if err != nil {
		return nil, fmt.Errorf("query outgoing: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}
