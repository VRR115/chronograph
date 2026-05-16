package storage_test

import (
	"context"
	"testing"

	"github.com/udaykr117/chronograph/internal/storage"
	"github.com/udaykr117/chronograph/internal/testutil"
)

func TestApplyMigrationsIsIdempotent(t *testing.T) {
	pool := testutil.NewEmptyPool(t)
	dir := testutil.MigrationsDir(t)

	first, err := storage.ApplyMigrations(context.Background(), pool, dir)
	if err != nil {
		t.Fatalf("ApplyMigrations first run: %v", err)
	}
	if len(first) == 0 {
		t.Fatal("expected first run to apply migrations")
	}

	second, err := storage.ApplyMigrations(context.Background(), pool, dir)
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
