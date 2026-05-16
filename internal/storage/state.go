package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Counts struct {
	Events          int
	Entities        int
	Edges           int
	EventLineage    int
	ProcessedEvents int
	ParkedEvents    int
	ConflictEvents  int
	RuleFirings     int
	Snapshots       int
}

func (s *ProjectionStore) Counts(ctx context.Context) (Counts, error) {
	if s == nil || s.pool == nil {
		return Counts{}, fmt.Errorf("projection store is not initialized")
	}
	var c Counts
	err := s.pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM events),
			(SELECT count(*) FROM entities),
			(SELECT count(*) FROM edges),
			(SELECT count(*) FROM event_lineage),
			(SELECT count(*) FROM processed_events),
			(SELECT count(*) FROM parked_events),
			(SELECT count(*) FROM conflict_events),
			(SELECT count(*) FROM rule_firings),
			(SELECT count(*) FROM snapshots)
	`).Scan(
		&c.Events,
		&c.Entities,
		&c.Edges,
		&c.EventLineage,
		&c.ProcessedEvents,
		&c.ParkedEvents,
		&c.ConflictEvents,
		&c.RuleFirings,
		&c.Snapshots,
	)
	if err != nil {
		return Counts{}, fmt.Errorf("read projection counts: %w", err)
	}
	return c, nil
}

func (s *ProjectionStore) StateHash(ctx context.Context) (string, error) {
	if s == nil || s.pool == nil {
		return "", fmt.Errorf("projection store is not initialized")
	}
	h := sha256.New()

	queries := []struct {
		label string
		query string
	}{
		{"entities", `
			SELECT entity_id, entity_type, version, last_event_id, state::text
			FROM entities
			ORDER BY entity_id
		`},
		{"events", `
			SELECT event_id, entity_id, version, jet_seq, payload::text
			FROM events
			ORDER BY jet_seq
		`},
		{"edges", `
			SELECT from_id, to_id, relationship, valid_from, valid_to, COALESCE(payload::text, ''),
			       confidence, support_count, avg_lag_ms
			FROM edges
			ORDER BY from_id, to_id, relationship, valid_from
		`},
		{"event_lineage", `
			SELECT cause_event_id, effect_event_id, rule_name
			FROM event_lineage
			ORDER BY cause_event_id, effect_event_id, rule_name
		`},
		{"parked_events", `
			SELECT event_id, entity_id, expected_version, actual_version, reason
			FROM parked_events
			ORDER BY entity_id, expected_version, event_id
		`},
		{"conflict_events", `
			SELECT entity_id, version, existing_event_id, conflicting_event_id, resolution_status
			FROM conflict_events
			ORDER BY entity_id, version, conflicting_event_id
		`},
		{"rule_firings", `
			SELECT rule_name, cause_event_id, cause_entity_id
			FROM rule_firings
			ORDER BY cause_event_id, rule_name
		`},
		{"snapshots", `
			SELECT entity_id, version, last_event_id, last_jet_seq, state::text
			FROM snapshots
			ORDER BY entity_id, version
		`},
	}

	for _, q := range queries {
		fmt.Fprintf(h, "## %s\n", q.label)
		if err := hashRows(ctx, h, s.pool, q.query); err != nil {
			return "", fmt.Errorf("hash %s: %w", q.label, err)
		}
	}

	return hex.EncodeToString(h.Sum(nil)), nil
}

func hashRows(ctx context.Context, w io.Writer, pool *pgxpool.Pool, query string) error {
	rows, err := pool.Query(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return err
		}
		for i, v := range vals {
			if i > 0 {
				_, _ = io.WriteString(w, "|")
			}
			fmt.Fprintf(w, "%v", v)
		}
		_, _ = io.WriteString(w, "\n")
	}
	return rows.Err()
}
