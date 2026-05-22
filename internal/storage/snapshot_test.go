package storage_test

import (
	"context"
	"testing"
	"time"

	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/storage"
	"github.com/udaykr117/chronograph/internal/testutil"
)

// TestSnapshotsWrittenAtInterval covers the snapshot path that the demo seed
// never exercises (entities only reach version 5). Lowers the snapshot
// interval to 2 and applies 5 events on one entity.
func TestSnapshotsWrittenAtInterval(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewPool(t)
	store := storage.NewProjectionStore(pool).WithSnapshotInterval(2)

	for v := 1; v <= 5; v++ {
		ev, err := events.NewRootEvent(
			"Tick",
			"counter",
			"counter-1",
			v,
			"snap-test",
			map[string]any{"tick": v, "status": "running"},
		)
		if err != nil {
			t.Fatalf("event v%d: %v", v, err)
		}
		if _, err := store.ApplyEvent(ctx, ev, uint64(v)); err != nil {
			t.Fatalf("apply v%d: %v", v, err)
		}
	}

	// Expect snapshots at v=2 and v=4.
	var snapVersions []int
	rows, err := pool.Query(ctx, `SELECT version FROM snapshots WHERE entity_id = $1 ORDER BY version`, "counter-1")
	if err != nil {
		t.Fatalf("query snapshots: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		snapVersions = append(snapVersions, v)
	}
	if len(snapVersions) != 2 || snapVersions[0] != 2 || snapVersions[1] != 4 {
		t.Fatalf("snapshot versions = %v, want [2 4]", snapVersions)
	}

	// EntityStateAt should reconstruct correctly via snapshot + tail replay.
	view, err := store.EntityStateAt(ctx, "counter-1", time.Now().UTC())
	if err != nil {
		t.Fatalf("state at: %v", err)
	}
	if view == nil {
		t.Fatal("expected state, got nil")
	}
	if view.Version != 5 {
		t.Fatalf("version = %d, want 5", view.Version)
	}
	if int(view.State["tick"].(float64)) != 5 {
		t.Fatalf("tick = %v, want 5", view.State["tick"])
	}
}

// TestSnapshotIntervalZeroDisablesWrites confirms passing interval=0 skips
// snapshot rows entirely.
func TestSnapshotIntervalZeroDisablesWrites(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewPool(t)
	store := storage.NewProjectionStore(pool).WithSnapshotInterval(0)

	ev, err := events.NewRootEvent("Tick", "counter", "c", 1, "snap-test", map[string]any{"x": 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyEvent(ctx, ev, 1); err != nil {
		t.Fatal(err)
	}

	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM snapshots`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("snapshot count = %d, want 0", count)
	}
}
