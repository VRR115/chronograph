package rules

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/udaykr117/chronograph/internal/events"
)

// Engine runs a fixed set of rules against each successfully applied event.
// It is safe for concurrent use only if the underlying transaction is unique
// per Apply call — typically driven by the projection store.
type Engine struct {
	rules []Rule
}

func NewEngine(rs ...Rule) *Engine {
	return &Engine{rules: rs}
}

func (e *Engine) Rules() []Rule { return e.rules }

// Apply runs every rule whose Match returns true against the cause event,
// inserting lineage rows and (unless in replay mode) outbox rows for derived
// events and upserting edges for assertions.
func (e *Engine) Apply(ctx context.Context, tx pgx.Tx, cause events.Event) error {
	if e == nil || len(e.rules) == 0 {
		return nil
	}

	h := NewHistory(tx)
	writeOutbox := !IsReplaying(ctx)
	nextVersions := map[string]int{}

	for _, rule := range e.rules {
		ok, err := rule.Match(ctx, cause, h)
		if err != nil {
			return fmt.Errorf("rule %s match: %w", rule.Name, err)
		}
		if !ok {
			continue
		}

		if err := recordRuleFiring(ctx, tx, rule.Name, cause); err != nil {
			return fmt.Errorf("rule %s record firing: %w", rule.Name, err)
		}

		if rule.Derive != nil {
			specs, err := rule.Derive(ctx, cause, h)
			if err != nil {
				return fmt.Errorf("rule %s derive: %w", rule.Name, err)
			}
			for _, spec := range specs {
				if err := emitDerived(ctx, tx, cause, rule, spec, nextVersions, writeOutbox); err != nil {
					return fmt.Errorf("rule %s emit: %w", rule.Name, err)
				}
			}
		}

		if rule.Assert != nil {
			asserts, err := rule.Assert(ctx, cause, h)
			if err != nil {
				return fmt.Errorf("rule %s assert: %w", rule.Name, err)
			}
			for _, a := range asserts {
				if err := upsertEdge(ctx, tx, a, rule.Confidence, cause.OccurredAt); err != nil {
					return fmt.Errorf("rule %s edge: %w", rule.Name, err)
				}
			}
		}

		if rule.Close != nil {
			closures, err := rule.Close(ctx, cause, h)
			if err != nil {
				return fmt.Errorf("rule %s close: %w", rule.Name, err)
			}
			for _, c := range closures {
				if err := closeEdges(ctx, tx, c, cause.OccurredAt); err != nil {
					return fmt.Errorf("rule %s close edge: %w", rule.Name, err)
				}
			}
		}
	}
	return nil
}

func emitDerived(
	ctx context.Context,
	tx pgx.Tx,
	cause events.Event,
	rule Rule,
	spec DerivedEventSpec,
	nextVersions map[string]int,
	writeOutbox bool,
) error {
	next, seen := nextVersions[spec.EntityID]
	if !seen {
		cur, err := readEntityVersion(ctx, tx, spec.EntityID)
		if err != nil {
			return err
		}
		next = cur + 1
	} else {
		next++
	}
	nextVersions[spec.EntityID] = next

	derived, err := events.NewDerivedEvent(cause, spec.EventType, spec.EntityType, spec.EntityID, next, spec.Payload)
	if err != nil {
		return fmt.Errorf("build derived event: %w", err)
	}
	// DerivedBy travels with the event through the outbox → JetStream → worker
	// re-apply path. The projection writes the event_lineage row at apply time
	// using (CausationID, EventID, DerivedBy), so the row references the
	// actual event_id in the events table — replay-safe.
	derived.DerivedBy = rule.Name

	if writeOutbox {
		if err := insertOutbox(ctx, tx, derived); err != nil {
			return err
		}
	}
	return nil
}

func readEntityVersion(ctx context.Context, tx pgx.Tx, entityID string) (int, error) {
	var v int
	err := tx.QueryRow(ctx, `SELECT version FROM entities WHERE entity_id = $1`, entityID).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read entity version: %w", err)
	}
	return v, nil
}

// recordRuleFiring writes an audit row for every rule that matched the cause
// event, regardless of whether the rule produced derivations, edges, or
// closures. M10's /context endpoint uses this for rules_fired.
func recordRuleFiring(ctx context.Context, tx pgx.Tx, ruleName string, cause events.Event) error {
	firingID, err := uuid.NewV7()
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO rule_firings (firing_id, rule_name, cause_event_id, cause_entity_id, fired_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (cause_event_id, rule_name) DO NOTHING
	`, firingID, ruleName, cause.EventID, cause.EntityID, cause.OccurredAt)
	if err != nil {
		return fmt.Errorf("insert rule_firing: %w", err)
	}
	return nil
}

func insertOutbox(ctx context.Context, tx pgx.Tx, ev events.Event) error {
	outboxID, err := uuid.NewV7()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (outbox_id, event_id, event)
		VALUES ($1, $2, $3)
	`, outboxID, ev.EventID, raw)
	if err != nil {
		return fmt.Errorf("insert outbox: %w", err)
	}
	return nil
}

// closeEdges stamps valid_to on every active edge matching the closure key.
// If c.ToID is empty, every active edge with (FromID, Relationship) closes —
// useful for recovery events that don't know specific downstreams.
func closeEdges(ctx context.Context, tx pgx.Tx, c EdgeClosure, validTo time.Time) error {
	_, err := tx.Exec(ctx, `
		UPDATE edges
		SET valid_to = $4
		WHERE from_id = $1
		  AND relationship = $2
		  AND ($3 = '' OR to_id = $3)
		  AND valid_to IS NULL
	`, c.FromID, c.Relationship, c.ToID, validTo)
	if err != nil {
		return fmt.Errorf("close edges: %w", err)
	}
	return nil
}

// upsertEdge keeps a single active row per (from, to, relationship) and
// accumulates a running average of confidence and lag across firings. M14 will
// swap this for a sliding-window stat. For now: arithmetic mean over support.
func upsertEdge(ctx context.Context, tx pgx.Tx, a EdgeAssertion, confidence float64, validFrom time.Time) error {
	var (
		existingID         uuid.UUID
		existingConfidence float64
		existingSupport    int
		existingLag        int
	)
	err := tx.QueryRow(ctx, `
		SELECT edge_id, confidence, support_count, avg_lag_ms
		FROM edges
		WHERE from_id = $1 AND to_id = $2 AND relationship = $3 AND valid_to IS NULL
	`, a.FromID, a.ToID, a.Relationship).Scan(&existingID, &existingConfidence, &existingSupport, &existingLag)

	if errors.Is(err, pgx.ErrNoRows) {
		edgeID, err := uuid.NewV7()
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO edges (
				edge_id, from_id, to_id, relationship, valid_from,
				confidence, support_count, avg_lag_ms
			)
			VALUES ($1, $2, $3, $4, $5, $6, 1, $7)
		`, edgeID, a.FromID, a.ToID, a.Relationship, validFrom, confidence, a.AvgLagMs)
		if err != nil {
			return fmt.Errorf("insert edge: %w", err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("read edge: %w", err)
	}

	newSupport := existingSupport + 1
	newConfidence := (existingConfidence*float64(existingSupport) + confidence) / float64(newSupport)
	newLag := existingLag
	if a.AvgLagMs > 0 {
		newLag = (existingLag*existingSupport + a.AvgLagMs) / newSupport
	}

	_, err = tx.Exec(ctx, `
		UPDATE edges
		SET confidence = $2, support_count = $3, avg_lag_ms = $4
		WHERE edge_id = $1
	`, existingID, newConfidence, newSupport, newLag)
	if err != nil {
		return fmt.Errorf("update edge: %w", err)
	}
	return nil
}
