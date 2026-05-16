package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// EntityView is the live entity row from the entities projection.
type EntityView struct {
	EntityID    string         `json:"entity_id"`
	EntityType  string         `json:"entity_type"`
	Version     int            `json:"version"`
	State       map[string]any `json:"state"`
	LastEventID uuid.UUID      `json:"last_event_id"`
	UpdatedAt   time.Time      `json:"updated_at"`
	CreatedAt   time.Time      `json:"created_at"`
}

// EntityAtView is an entity state computed by replaying events up to AsOf.
type EntityAtView struct {
	EntityID   string         `json:"entity_id"`
	EntityType string         `json:"entity_type"`
	Version    int            `json:"version"`
	State      map[string]any `json:"state"`
	AsOf       time.Time      `json:"as_of"`
}

// EventSummary is the compact event shape returned by list/search endpoints.
type EventSummary struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	EntityType string    `json:"entity_type"`
	EntityID   string    `json:"entity_id"`
	Version    int       `json:"version"`
	OccurredAt time.Time `json:"occurred_at"`
}

// EntityDiffValue is a single field-level change between two states.
type EntityDiffValue struct {
	From any `json:"from"`
	To   any `json:"to"`
}

// EntityDiffView is the difference between an entity's state at two timestamps.
// With JSONB merge semantics, keys never disappear — so Removed is omitted.
type EntityDiffView struct {
	EntityID      string                     `json:"entity_id"`
	From          time.Time                  `json:"from"`
	To            time.Time                  `json:"to"`
	FromVersion   int                        `json:"from_version"`
	ToVersion     int                        `json:"to_version"`
	Added         map[string]any             `json:"added,omitempty"`
	Changed       map[string]EntityDiffValue `json:"changed,omitempty"`
	EventsBetween []EventSummary             `json:"events_between"`
}

// CausalChainNode is one step in a backwards walk through event_lineage.
// For nodes at depth > 0, CausedEventID points to the depth-1 node this event
// caused via RuleName — the arrow direction that's useful for visualization.
type CausalChainNode struct {
	EventID       uuid.UUID  `json:"event_id"`
	EventType     string     `json:"event_type"`
	EntityID      string     `json:"entity_id"`
	Version       int        `json:"version"`
	OccurredAt    time.Time  `json:"occurred_at"`
	CausedEventID *uuid.UUID `json:"caused_event_id,omitempty"`
	RuleName      *string    `json:"rule_name,omitempty"`
	Depth         int        `json:"depth"`
}

// CausalChainView is the result of walking lineage backwards from the
// recent events of an entity. Limit caps how many recent events anchor the
// walk (most recent first); Depth caps how many steps back per anchor.
type CausalChainView struct {
	EntityID string            `json:"entity_id"`
	Depth    int               `json:"depth"`
	Limit    int               `json:"limit"`
	Nodes    []CausalChainNode `json:"nodes"`
}

// DownstreamEdge is one (from, rel, to) tuple at a given traversal depth.
type DownstreamEdge struct {
	From         string  `json:"from"`
	To           string  `json:"to"`
	Relationship string  `json:"relationship"`
	Confidence   float64 `json:"confidence"`
	SupportCount int     `json:"support_count"`
	Depth        int     `json:"depth"`
}

// DownstreamView is the result of a typed BFS over edges, optionally as of a
// past timestamp (point-in-time graph).
type DownstreamView struct {
	EntityID     string           `json:"entity_id"`
	Relationship string           `json:"relationship"`
	Depth        int              `json:"depth"`
	AsOf         time.Time        `json:"as_of"`
	Edges        []DownstreamEdge `json:"edges"`
	Truncated    bool             `json:"truncated"`
}

// SearchResult is the paged list of events matching a search filter.
type SearchResult struct {
	Events []EventSummary `json:"events"`
	Count  int            `json:"count"`
}

// ReadEntity returns the live entity state, or nil if not found.
func (s *ProjectionStore) ReadEntity(ctx context.Context, entityID string) (*EntityView, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("projection store is not initialized")
	}
	var view EntityView
	var stateBytes []byte
	err := s.pool.QueryRow(ctx, `
		SELECT entity_id, entity_type, version, state, last_event_id, created_at, updated_at
		FROM entities
		WHERE entity_id = $1
	`, entityID).Scan(
		&view.EntityID, &view.EntityType, &view.Version, &stateBytes,
		&view.LastEventID, &view.CreatedAt, &view.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read entity: %w", err)
	}
	if err := json.Unmarshal(stateBytes, &view.State); err != nil {
		return nil, fmt.Errorf("decode entity state: %w", err)
	}
	return &view, nil
}

// EntityStateAt replays all events for entityID with occurred_at <= asOf,
// applying JSONB-merge semantics (later wins per key) to reconstruct state.
func (s *ProjectionStore) EntityStateAt(ctx context.Context, entityID string, asOf time.Time) (*EntityAtView, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("projection store is not initialized")
	}
	rows, err := s.pool.Query(ctx, `
		SELECT entity_type, version, payload, occurred_at
		FROM events
		WHERE entity_id = $1 AND occurred_at <= $2
		ORDER BY version ASC
	`, entityID, asOf)
	if err != nil {
		return nil, fmt.Errorf("query events for replay: %w", err)
	}
	defer rows.Close()

	view := &EntityAtView{
		EntityID: entityID,
		State:    map[string]any{},
		AsOf:     asOf,
	}
	var found bool
	for rows.Next() {
		var (
			entityType string
			version    int
			payload    json.RawMessage
			occurredAt time.Time
		)
		if err := rows.Scan(&entityType, &version, &payload, &occurredAt); err != nil {
			return nil, err
		}
		var fields map[string]any
		if err := json.Unmarshal(payload, &fields); err != nil {
			return nil, fmt.Errorf("decode payload v%d: %w", version, err)
		}
		for k, v := range fields {
			view.State[k] = v
		}
		view.EntityType = entityType
		view.Version = version
		found = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !found {
		return nil, nil
	}
	return view, nil
}

// EntityDiff computes the diff of an entity's state between two timestamps,
// plus the list of events that occurred in the interval (from, to].
func (s *ProjectionStore) EntityDiff(ctx context.Context, entityID string, from, to time.Time) (*EntityDiffView, error) {
	if !to.After(from) && !to.Equal(from) {
		return nil, fmt.Errorf("'to' must be >= 'from'")
	}

	fromState, err := s.EntityStateAt(ctx, entityID, from)
	if err != nil {
		return nil, err
	}
	toState, err := s.EntityStateAt(ctx, entityID, to)
	if err != nil {
		return nil, err
	}
	if toState == nil {
		return nil, nil
	}

	rows, err := s.pool.Query(ctx, `
		SELECT event_id, event_type, entity_type, entity_id, version, occurred_at
		FROM events
		WHERE entity_id = $1 AND occurred_at > $2 AND occurred_at <= $3
		ORDER BY version ASC
	`, entityID, from, to)
	if err != nil {
		return nil, fmt.Errorf("query events between: %w", err)
	}
	defer rows.Close()

	var between []EventSummary
	for rows.Next() {
		var ev EventSummary
		if err := rows.Scan(&ev.EventID, &ev.EventType, &ev.EntityType, &ev.EntityID, &ev.Version, &ev.OccurredAt); err != nil {
			return nil, err
		}
		between = append(between, ev)
	}

	diff := &EntityDiffView{
		EntityID:      entityID,
		From:          from,
		To:            to,
		ToVersion:     toState.Version,
		EventsBetween: between,
	}
	if fromState != nil {
		diff.FromVersion = fromState.Version
	}

	added := map[string]any{}
	changed := map[string]EntityDiffValue{}
	for k, newVal := range toState.State {
		if fromState == nil {
			added[k] = newVal
			continue
		}
		oldVal, exists := fromState.State[k]
		if !exists {
			added[k] = newVal
			continue
		}
		if !jsonEqual(oldVal, newVal) {
			changed[k] = EntityDiffValue{From: oldVal, To: newVal}
		}
	}
	if len(added) > 0 {
		diff.Added = added
	}
	if len(changed) > 0 {
		diff.Changed = changed
	}
	return diff, nil
}

// CausalChain walks event_lineage backwards from the most recent `limit`
// events of entityID, surfacing causal predecessors up to depth.
func (s *ProjectionStore) CausalChain(ctx context.Context, entityID string, depth, limit int) (*CausalChainView, error) {
	if depth < 0 {
		depth = 0
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 500 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, `
		WITH RECURSIVE chain AS (
			SELECT
				event_id, event_type, entity_id, version, occurred_at,
				NULL::uuid AS caused_event_id, NULL::text AS rule_name, 0 AS depth,
				ARRAY[event_id] AS visited
			FROM (
				SELECT e.event_id, e.event_type, e.entity_id, e.version, e.occurred_at
				FROM events e
				WHERE e.entity_id = $1
				ORDER BY e.occurred_at DESC, e.version DESC
				LIMIT $3
			) AS anchor

			UNION ALL

			SELECT
				e.event_id, e.event_type, e.entity_id, e.version, e.occurred_at,
				c.event_id AS caused_event_id, l.rule_name, c.depth + 1,
				c.visited || e.event_id
			FROM chain c
			JOIN event_lineage l ON l.effect_event_id = c.event_id
			JOIN events e ON e.event_id = l.cause_event_id
			WHERE c.depth < $2 AND NOT (e.event_id = ANY(c.visited))
		)
		SELECT event_id, event_type, entity_id, version, occurred_at,
		       caused_event_id, rule_name, depth
		FROM chain
		ORDER BY depth ASC, occurred_at ASC, version ASC
	`, entityID, depth, limit)
	if err != nil {
		return nil, fmt.Errorf("walk causal chain: %w", err)
	}
	defer rows.Close()

	var nodes []CausalChainNode
	for rows.Next() {
		var n CausalChainNode
		if err := rows.Scan(
			&n.EventID, &n.EventType, &n.EntityID, &n.Version, &n.OccurredAt,
			&n.CausedEventID, &n.RuleName, &n.Depth,
		); err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &CausalChainView{
		EntityID: entityID,
		Depth:    depth,
		Limit:    limit,
		Nodes:    nodes,
	}, nil
}

// Downstream performs a typed BFS through edges from entityID following a
// single relationship label, with cycle protection and depth cap. The asOf
// timestamp filters edges by their valid_from / valid_to window — pass
// time.Now() for the current graph, or a past timestamp for point-in-time.
func (s *ProjectionStore) Downstream(ctx context.Context, entityID, relationship string, depth int, asOf time.Time) (*DownstreamView, error) {
	if depth < 1 {
		depth = 1
	}
	const hardCap = 64
	if depth > hardCap {
		depth = hardCap
	}
	if asOf.IsZero() {
		asOf = time.Now().UTC()
	}
	rows, err := s.pool.Query(ctx, `
		WITH RECURSIVE traversal AS (
			SELECT
				e.from_id, e.to_id, e.relationship, e.confidence, e.support_count,
				1 AS depth,
				ARRAY[e.from_id, e.to_id] AS path
			FROM edges e
			WHERE e.from_id = $1
			  AND e.relationship = $2
			  AND e.valid_from <= $4
			  AND (e.valid_to IS NULL OR e.valid_to > $4)

			UNION ALL

			SELECT
				e.from_id, e.to_id, e.relationship, e.confidence, e.support_count,
				t.depth + 1,
				t.path || e.to_id
			FROM traversal t
			JOIN edges e
			  ON e.from_id = t.to_id
			 AND e.relationship = t.relationship
			 AND e.valid_from <= $4
			 AND (e.valid_to IS NULL OR e.valid_to > $4)
			WHERE t.depth < $3 AND NOT (e.to_id = ANY(t.path))
		)
		SELECT from_id, to_id, relationship, confidence, support_count, depth
		FROM traversal
		ORDER BY depth ASC, from_id ASC, to_id ASC
	`, entityID, relationship, depth, asOf)
	if err != nil {
		return nil, fmt.Errorf("walk downstream: %w", err)
	}
	defer rows.Close()

	var edges []DownstreamEdge
	for rows.Next() {
		var e DownstreamEdge
		if err := rows.Scan(&e.From, &e.To, &e.Relationship, &e.Confidence, &e.SupportCount, &e.Depth); err != nil {
			return nil, err
		}
		edges = append(edges, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	truncated := false
	for _, e := range edges {
		if e.Depth >= depth {
			truncated = true
			break
		}
	}

	return &DownstreamView{
		EntityID:     entityID,
		Relationship: relationship,
		Depth:        depth,
		AsOf:         asOf,
		Edges:        edges,
		Truncated:    truncated,
	}, nil
}

// SearchEvents returns up to limit events matching the given filters.
// Empty filters match anything (use with care + small limit).
func (s *ProjectionStore) SearchEvents(ctx context.Context, eventType, entityID string, limit int) (*SearchResult, error) {
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT event_id, event_type, entity_type, entity_id, version, occurred_at
		FROM events
		WHERE ($1 = '' OR event_type = $1)
		  AND ($2 = '' OR entity_id = $2)
		ORDER BY occurred_at DESC, version DESC
		LIMIT $3
	`, eventType, entityID, limit)
	if err != nil {
		return nil, fmt.Errorf("search events: %w", err)
	}
	defer rows.Close()

	var out []EventSummary
	for rows.Next() {
		var ev EventSummary
		if err := rows.Scan(&ev.EventID, &ev.EventType, &ev.EntityType, &ev.EntityID, &ev.Version, &ev.OccurredAt); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &SearchResult{Events: out, Count: len(out)}, nil
}

// jsonEqual compares two decoded JSON values for structural equality.
// Faster paths exist but JSON round-trip is fine for diff comparisons.
func jsonEqual(a, b any) bool {
	ab, err := json.Marshal(a)
	if err != nil {
		return false
	}
	bb, err := json.Marshal(b)
	if err != nil {
		return false
	}
	return string(ab) == string(bb)
}
