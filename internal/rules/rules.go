package rules

import (
	"context"

	"github.com/udaykr117/chronograph/internal/events"
)

// Rule is a deterministic causal pattern. It runs after a successful event apply
// inside the projection transaction. M14 will replace these with streaming P(B|A)
// / lift over a sliding window — the engine API stays the same.
type Rule struct {
	Name       string
	Match      MatchFunc
	Derive     DeriveFunc
	Assert     AssertFunc
	Confidence float64
}

type MatchFunc func(ctx context.Context, e events.Event, h *History) (bool, error)
type DeriveFunc func(ctx context.Context, e events.Event, h *History) ([]DerivedEventSpec, error)
type AssertFunc func(ctx context.Context, e events.Event, h *History) ([]EdgeAssertion, error)

// DerivedEventSpec is a template for an event that the rule wants to emit.
// The engine assigns Version based on the target entity's current state.
type DerivedEventSpec struct {
	EventType  string
	EntityType string
	EntityID   string
	Payload    any
}

// EdgeAssertion declares a typed relationship between two entities.
// Relationship must exist in the relationship_types table.
type EdgeAssertion struct {
	FromID       string
	ToID         string
	Relationship string
	AvgLagMs     int
}
