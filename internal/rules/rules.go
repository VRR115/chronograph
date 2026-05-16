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
	Close      CloseFunc
	Confidence float64
}

type MatchFunc func(ctx context.Context, e events.Event, h *History) (bool, error)
type DeriveFunc func(ctx context.Context, e events.Event, h *History) ([]DerivedEventSpec, error)
type AssertFunc func(ctx context.Context, e events.Event, h *History) ([]EdgeAssertion, error)
type CloseFunc func(ctx context.Context, e events.Event, h *History) ([]EdgeClosure, error)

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

// EdgeClosure marks an active edge as historical by stamping valid_to.
// ToID may be empty to mean "any target", in which case every active edge
// matching (FromID, Relationship) is closed. After closure, the cause event's
// OccurredAt is recorded as valid_to so point-in-time traversal sees the edge
// as inactive at the right moment.
type EdgeClosure struct {
	FromID       string
	ToID         string
	Relationship string
}
