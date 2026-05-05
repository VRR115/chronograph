package storage

import "github.com/jackc/pgx/v5/pgxpool"

type ProjectionStore struct {
	pool *pgxpool.Pool
}

func NewProjectionStore(pool *pgxpool.Pool) *ProjectionStore {
	return &ProjectionStore{pool: pool}
}
