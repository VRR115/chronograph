package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// GraphNode is one entity in a /graph response. State is the projected JSONB
// at AsOf — at present it's the current entities row; in the past it's the
// JSONB-merged replay up to AsOf (same path as EntityStateAt).
type GraphNode struct {
	EntityID   string         `json:"entity_id"`
	EntityType string         `json:"entity_type"`
	Version    int            `json:"version"`
	State      map[string]any `json:"state"`
}

// GraphEdge is one (from, rel, to) tuple active at AsOf. ValidTo is nil for
// edges that are still open.
type GraphEdge struct {
	From         string     `json:"from"`
	To           string     `json:"to"`
	Relationship string     `json:"relationship"`
	Confidence   float64    `json:"confidence"`
	SupportCount int        `json:"support_count"`
	ValidFrom    time.Time  `json:"valid_from"`
	ValidTo      *time.Time `json:"valid_to,omitempty"`
}

// GraphView is the whole projected graph at one moment, the payload behind
// GET /graph?ts=... Picked up by the UI's scrubber for time-travel rendering.
type GraphView struct {
	AsOf  time.Time   `json:"as_of"`
	Nodes []GraphNode `json:"nodes"`
	Edges []GraphEdge `json:"edges"`
}

// Graph returns every entity + every active edge at AsOf. When AsOf is zero we
// short-circuit to the live entities table for speed; otherwise we replay per
// entity (N+1, but the demo has ~7 entities so it's fine).
func (s *ProjectionStore) Graph(ctx context.Context, asOf time.Time) (*GraphView, error) {
	view := &GraphView{AsOf: asOf}

	if asOf.IsZero() {
		nodes, err := s.liveNodes(ctx)
		if err != nil {
			return nil, err
		}
		view.Nodes = nodes
		view.AsOf = time.Now().UTC()
	} else {
		ids, err := s.entitiesExistingAt(ctx, asOf)
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			at, err := s.EntityStateAt(ctx, id, asOf)
			if err != nil {
				return nil, fmt.Errorf("state at for %s: %w", id, err)
			}
			if at == nil {
				continue
			}
			view.Nodes = append(view.Nodes, GraphNode{
				EntityID:   at.EntityID,
				EntityType: at.EntityType,
				Version:    at.Version,
				State:      at.State,
			})
		}
	}

	edges, err := s.edgesAt(ctx, view.AsOf)
	if err != nil {
		return nil, err
	}
	view.Edges = edges
	return view, nil
}

func (s *ProjectionStore) liveNodes(ctx context.Context) ([]GraphNode, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT entity_id, entity_type, version, state
		FROM entities
		ORDER BY entity_id
	`)
	if err != nil {
		return nil, fmt.Errorf("list entities: %w", err)
	}
	defer rows.Close()

	var out []GraphNode
	for rows.Next() {
		var n GraphNode
		var raw []byte
		if err := rows.Scan(&n.EntityID, &n.EntityType, &n.Version, &raw); err != nil {
			return nil, err
		}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &n.State); err != nil {
				return nil, fmt.Errorf("decode state for %s: %w", n.EntityID, err)
			}
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// entitiesExistingAt returns the IDs of entities whose first event happened at
// or before AsOf. Used to skip entities that didn't exist yet at the scrubbed
// timestamp.
func (s *ProjectionStore) entitiesExistingAt(ctx context.Context, asOf time.Time) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT entity_id
		FROM events
		WHERE occurred_at <= $1
		ORDER BY entity_id
	`, asOf)
	if err != nil {
		return nil, fmt.Errorf("entities at ts: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *ProjectionStore) edgesAt(ctx context.Context, asOf time.Time) ([]GraphEdge, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT from_id, to_id, relationship, confidence, support_count, valid_from, valid_to
		FROM edges
		WHERE valid_from <= $1
		  AND (valid_to IS NULL OR valid_to > $1)
		ORDER BY from_id, to_id, relationship
	`, asOf)
	if err != nil {
		return nil, fmt.Errorf("edges at ts: %w", err)
	}
	defer rows.Close()

	var out []GraphEdge
	for rows.Next() {
		var e GraphEdge
		var validTo *time.Time
		if err := rows.Scan(&e.From, &e.To, &e.Relationship, &e.Confidence, &e.SupportCount, &e.ValidFrom, &validTo); err != nil {
			return nil, err
		}
		e.ValidTo = validTo
		out = append(out, e)
	}
	return out, rows.Err()
}

// TimelineMarker is one event on the global event axis. The UI scrubber uses
// these to draw tick marks where projection state actually changes.
type TimelineMarker struct {
	Timestamp  time.Time `json:"ts"`
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	EntityID   string    `json:"entity_id"`
	EntityType string    `json:"entity_type"`
}

// TimelineView is the axis range plus a sampled list of markers. First/Last
// are the boundary timestamps the scrubber clamps to.
type TimelineView struct {
	First   time.Time        `json:"first"`
	Last    time.Time        `json:"last"`
	Count   int              `json:"count"`
	Markers []TimelineMarker `json:"markers"`
}

// Timeline returns the global event range plus up to `limit` markers (newest
// first, then reversed to chronological for UI rendering). The point isn't to
// stream every event — it's to give the scrubber meaningful tick positions.
func (s *ProjectionStore) Timeline(ctx context.Context, limit int) (*TimelineView, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}

	view := &TimelineView{}
	if err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(MIN(occurred_at), '1970-01-01'::timestamptz),
		       COALESCE(MAX(occurred_at), '1970-01-01'::timestamptz),
		       COUNT(*)
		FROM events
	`).Scan(&view.First, &view.Last, &view.Count); err != nil {
		return nil, fmt.Errorf("timeline bounds: %w", err)
	}
	if view.Count == 0 {
		return view, nil
	}

	rows, err := s.pool.Query(ctx, `
		SELECT event_id, event_type, entity_id, entity_type, occurred_at
		FROM events
		ORDER BY occurred_at ASC, version ASC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("timeline markers: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var m TimelineMarker
		if err := rows.Scan(&m.EventID, &m.EventType, &m.EntityID, &m.EntityType, &m.Timestamp); err != nil {
			return nil, err
		}
		view.Markers = append(view.Markers, m)
	}
	return view, rows.Err()
}
