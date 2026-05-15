package storage

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestApplyMigrationsIsIdempotent(t *testing.T) {
	pool := newMigrationTestPool(t)

	first, err := ApplyMigrations(context.Background(), pool, "../../migrations")
	if err != nil {
		t.Fatalf("ApplyMigrations first run: %v", err)
	}
	if len(first) == 0 {
		t.Fatal("expected first run to apply migrations")
	}

	second, err := ApplyMigrations(context.Background(), pool, "../../migrations")
	if err != nil {
		t.Fatalf("ApplyMigrations second run: %v", err)
	}
	if len(second) != 0 {
		t.Fatalf("expected second run to apply nothing, got %v", second)
	}

	var trackedCount int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM schema_migrations`,
	).Scan(&trackedCount); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if trackedCount != len(first) {
		t.Fatalf("schema_migrations count = %d, want %d", trackedCount, len(first))
	}

	for _, name := range first {
		var exists bool
		if err := pool.QueryRow(context.Background(),
			`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE name = $1)`,
			name,
		).Scan(&exists); err != nil {
			t.Fatalf("check %s: %v", name, err)
		}
		if !exists {
			t.Fatalf("migration %s not tracked", name)
		}
	}
}

func newMigrationTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("set DATABASE_URL to run migration tests")
	}

	ctx := context.Background()
	adminPool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	defer adminPool.Close()

	schemaName := fmt.Sprintf("chronograph_migrate_%s", strings.ReplaceAll(t.Name(), "/", "_"))
	if _, err := adminPool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName)); err != nil {
		t.Fatalf("drop test schema: %v", err)
	}
	if _, err := adminPool.Exec(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schemaName)); err != nil {
		t.Fatalf("create test schema: %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminPool.Exec(context.Background(), fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName))
	})

	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatalf("parse database url: %v", err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schemaName

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatalf("connect to test schema: %v", err)
	}
	t.Cleanup(pool.Close)

	return pool
}
