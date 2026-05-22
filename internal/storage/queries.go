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

// ContextView is the Knowledge Twin payload: everything an AI agent needs to
// reason about one entity in a single response. Composed from the same queries
// as the individual endpoints, evaluated at AsOf.
type ContextView struct {
	EntityID      string              `json:"entity_id"`
	EntityType    string              `json:"entity_type"`
	Version       int                 `json:"version"`
	LiveState     map[string]any      `json:"live_state"`
	Relationships map[string][]string `json:"relationships,omitempty"`
	ReferencedBy  map[string][]string `json:"referenced_by,omitempty"`
	RecentEvents  []EventSummary      `json:"recent_events"`
	CausalChain   []CausalChainNode   `json:"causal_chain,omitempty"`
	RulesFired    []string            `json:"rules_fired"`
	AsOf          time.Time           `json:"as_of"`
}

// ContextOptions tunes the size and time-of-day of the Knowledge Twin payload.
// All fields have sane defaults — zero values produce a useful response.
type ContextOptions struct {
	AsOf       time.Time // defaults to now()
	EventLimit int       // recent_events cap; default 20
	ChainDepth int       // causal_chain back-walk depth; default 3
	ChainLimit int       // anchor events to walk from; default 5
}

// EntityContext composes the single-call Knowledge Twin response. Returns nil
// if the entity has no live row yet (404). Sub-queries run sequentially —
// total time stays under ~20ms for the demo dataset.
func (s *ProjectionStore) EntityContext(ctx context.Context, entityID string, opts ContextOptions) (*ContextView, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("projection store is not initialized")
	}
	if opts.AsOf.IsZero() {
		opts.AsOf = time.Now().UTC()
	}
	if opts.EventLimit <= 0 {
		opts.EventLimit = 20
	}
	if opts.ChainDepth <= 0 {
		opts.ChainDepth = 3
	}
	if opts.ChainLimit <= 0 {
		opts.ChainLimit = 5
	}

	entity, err := s.ReadEntity(ctx, entityID)
	if err != nil {
		return nil, err
	}
	if entity == nil {
		return nil, nil
	}

	view := &ContextView{
		EntityID:   entity.EntityID,
		EntityType: entity.EntityType,
		Version:    entity.Version,
		LiveState:  entity.State,
		AsOf:       opts.AsOf,
	}

	outgoing, incoming, err := s.relationshipsAt(ctx, entityID, opts.AsOf)
	if err != nil {
		return nil, fmt.Errorf("relationships: %w", err)
	}
	if len(outgoing) > 0 {
		view.Relationships = outgoing
	}
	if len(incoming) > 0 {
		view.ReferencedBy = incoming
	}

	events, err := s.recentEventsForEntity(ctx, entityID, opts.AsOf, opts.EventLimit)
	if err != nil {
		return nil, fmt.Errorf("recent events: %w", err)
	}
	view.RecentEvents = events

	chain, err := s.CausalChain(ctx, entityID, opts.ChainDepth, opts.ChainLimit)
	if err != nil {
		return nil, fmt.Errorf("causal chain: %w", err)
	}
	if chain != nil {
		view.CausalChain = chain.Nodes
	}

	rules, err := s.rulesFiredFor(ctx, entityID)
	if err != nil {
		return nil, fmt.Errorf("rules fired: %w", err)
	}
	view.RulesFired = rules

	return view, nil
}

// relationshipsAt groups active edges around entityID into outgoing/incoming
// maps keyed by relationship label, filtered to the asOf timestamp. Single
// query with a UNION ALL so both directions hit the index once.
func (s *ProjectionStore) relationshipsAt(ctx context.Context, entityID string, asOf time.Time) (map[string][]string, map[string][]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT direction, relationship, neighbor FROM (
			SELECT 'out'::text AS direction, relationship, to_id AS neighbor
			FROM edges
			WHERE from_id = $1
			  AND valid_from <= $2
			  AND (valid_to IS NULL OR valid_to > $2)
			UNION ALL
			SELECT 'in'::text AS direction, relationship, from_id AS neighbor
			FROM edges
			WHERE to_id = $1
			  AND valid_from <= $2
			  AND (valid_to IS NULL OR valid_to > $2)
		) AS rel
		ORDER BY direction, relationship, neighbor
	`, entityID, asOf)
	if err != nil {
		return nil, nil, fmt.Errorf("query relationships: %w", err)
	}
	defer rows.Close()

	outgoing := map[string][]string{}
	incoming := map[string][]string{}
	for rows.Next() {
		var direction, rel, neighbor string
		if err := rows.Scan(&direction, &rel, &neighbor); err != nil {
			return nil, nil, err
		}
		if direction == "out" {
			outgoing[rel] = append(outgoing[rel], neighbor)
		} else {
			incoming[rel] = append(incoming[rel], neighbor)
		}
	}
	return outgoing, incoming, rows.Err()
}

func (s *ProjectionStore) recentEventsForEntity(ctx context.Context, entityID string, asOf time.Time, limit int) ([]EventSummary, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT event_id, event_type, entity_type, entity_id, version, occurred_at
		FROM events
		WHERE entity_id = $1 AND occurred_at <= $2
		ORDER BY occurred_at DESC, version DESC
		LIMIT $3
	`, entityID, asOf, limit)
	if err != nil {
		return nil, err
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
	return out, rows.Err()
}

// PruneRuleFirings deletes rule_firings rows older than the given timestamp.
// Intended for an operator cron — rule_firings grows monotonically otherwise.
//
// NOTE: pruning breaks replay determinism. The state hash includes
// rule_firings, so a replay of the original event stream will regenerate
// every firing. After pruning, the live hash and the replay hash will
// diverge. Either accept that or prune both halves with the same cutoff.
func (s *ProjectionStore) PruneRuleFirings(ctx context.Context, olderThan time.Time) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, fmt.Errorf("projection store is not initialized")
	}
	tag, err := s.pool.Exec(ctx, `DELETE FROM rule_firings WHERE fired_at < $1`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("prune rule_firings: %w", err)
	}
	return tag.RowsAffected(), nil
}

// rulesFiredFor returns distinct rule names that matched events on this
// entity. Reads the rule_firings audit table so Assert-only and Close-only
// rules (which don't write event_lineage) are included.
func (s *ProjectionStore) rulesFiredFor(ctx context.Context, entityID string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT rule_name
		FROM rule_firings
		WHERE cause_entity_id = $1
		ORDER BY rule_name
	`, entityID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	if out == nil {
		out = []string{}
	}
	return out, rows.Err()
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

// EntityStateAt reconstructs an entity's state at the given timestamp. Uses
// the latest snapshot before asOf (if any) as a starting point and replays
// only the events newer than that snapshot. Without snapshots, falls back to
// full event replay from version 1.
func (s *ProjectionStore) EntityStateAt(ctx context.Context, entityID string, asOf time.Time) (*EntityAtView, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("projection store is not initialized")
	}

	view := &EntityAtView{
		EntityID: entityID,
		State:    map[string]any{},
		AsOf:     asOf,
	}
	startVersion := 0
	var found bool

	// Try to skip ahead via snapshot.
	var (
		snapEntityType string
		snapVersion    int
		snapState      []byte
	)
	err := s.pool.QueryRow(ctx, `
		SELECT entity_type, version, state
		FROM snapshots
		WHERE entity_id = $1 AND snapshot_at <= $2
		ORDER BY snapshot_at DESC, version DESC
		LIMIT 1
	`, entityID, asOf).Scan(&snapEntityType, &snapVersion, &snapState)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// no snapshot — keep startVersion = 0
	case err != nil:
		return nil, fmt.Errorf("read snapshot: %w", err)
	default:
		if err := json.Unmarshal(snapState, &view.State); err != nil {
			return nil, fmt.Errorf("decode snapshot state: %w", err)
		}
		view.EntityType = snapEntityType
		view.Version = snapVersion
		startVersion = snapVersion
		found = true
	}

	rows, err := s.pool.Query(ctx, `
		SELECT entity_type, version, payload
		FROM events
		WHERE entity_id = $1 AND version > $2 AND occurred_at <= $3
		ORDER BY version ASC
	`, entityID, startVersion, asOf)
	if err != nil {
		return nil, fmt.Errorf("query events for replay: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			entityType string
			version    int
			payload    json.RawMessage
		)
		if err := rows.Scan(&entityType, &version, &payload); err != nil {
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
