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

// DefaultSnapshotInterval is the per-entity version cadence at which snapshots
// are written. Bounds EntityStateAt replay cost to ~N event merges.
const DefaultSnapshotInterval = 50

type ProjectionStore struct {
	pool             *pgxpool.Pool
	rules            RuleApplier
	snapshotInterval int
}

func NewProjectionStore(pool *pgxpool.Pool) *ProjectionStore {
	return &ProjectionStore{pool: pool, snapshotInterval: DefaultSnapshotInterval}
}

// WithRules attaches a rules engine to the store. Returns the store for chaining.
// Passing nil disables rule execution.
func (s *ProjectionStore) WithRules(r RuleApplier) *ProjectionStore {
	s.rules = r
	return s
}

// WithSnapshotInterval overrides the default snapshot cadence. Tests use this
// to exercise the snapshot path without seeding 50+ events. Zero or negative
// values disable snapshot writes entirely.
func (s *ProjectionStore) WithSnapshotInterval(n int) *ProjectionStore {
	s.snapshotInterval = n
	return s
}
