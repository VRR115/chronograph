package storage

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/udaykr117/chronograph/internal/events"
)

// RuleApplier runs causal rules after a successful event apply. It is invoked
// inside the projection transaction so derivations land atomically with the
// triggering event mirror and entity update.
type RuleApplier interface {
	Apply(ctx context.Context, tx pgx.Tx, cause events.Event) error
}

type ProjectionStore struct {
	pool  *pgxpool.Pool
	rules RuleApplier
}

func NewProjectionStore(pool *pgxpool.Pool) *ProjectionStore {
	return &ProjectionStore{pool: pool}
}

// WithRules attaches a rules engine to the store. Returns the store for chaining.
// Passing nil disables rule execution.
func (s *ProjectionStore) WithRules(r RuleApplier) *ProjectionStore {
	s.rules = r
	return s
}
