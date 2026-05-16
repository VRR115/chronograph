package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/storage"
	"github.com/udaykr117/chronograph/internal/stream"
	"github.com/udaykr117/chronograph/internal/worker"
)

func TestReplayReproducesStateHash(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	natsURL := os.Getenv("CHRONOGRAPH_NATS_URL")
	if databaseURL == "" || natsURL == "" {
		t.Skip("set DATABASE_URL and CHRONOGRAPH_NATS_URL to run replay integration test")
	}

	ctx := context.Background()
	pool := newReplayTestPool(t, databaseURL)
	store := storage.NewProjectionStore(pool)

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect to nats: %v", err)
	}
	t.Cleanup(func() { _ = nc.Drain() })

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("init jetstream: %v", err)
	}

	publisher, err := stream.NewPublisher(nc)
	if err != nil {
		t.Fatalf("create publisher: %v", err)
	}
	if err := publisher.EnsureStream(ctx); err != nil {
		t.Fatalf("ensure stream: %v", err)
	}

	type publishStep struct {
		event  events.Event
		jetSeq uint64
	}

	// Unique entity IDs per run + Until-bounded replay means we share the
	// production stream without nuking it. Cleanup purges only the subjects
	// this test published to.
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	asset := "asset-replay-" + suffix
	other := "asset-other-" + suffix

	t.Cleanup(func() {
		ctx := context.Background()
		if s, err := js.Stream(ctx, stream.StreamName); err == nil {
			_ = s.Purge(ctx, jetstream.WithPurgeSubject(stream.SubjectRoot+".Asset."+asset))
			_ = s.Purge(ctx, jetstream.WithPurgeSubject(stream.SubjectRoot+".Asset."+other))
		}
	})

	e1 := mustEvent(t, asset, 1, "created")
	e3 := mustEvent(t, asset, 3, "finalized")
	e2 := mustEvent(t, asset, 2, "updated")
	e4 := mustEvent(t, other, 1, "other-init")

	publishOrder := []events.Event{e1, e3, e2, e4}
	steps := make([]publishStep, 0, len(publishOrder))
	for _, ev := range publishOrder {
		seq := mustPublish(ctx, t, js, ev)
		steps = append(steps, publishStep{event: ev, jetSeq: seq})
	}
	firstSeq := steps[0].jetSeq
	lastSeq := steps[len(steps)-1].jetSeq

	processor := worker.NewProcessor(store)
	for _, s := range steps {
		if err := processor.Handle(ctx, s.event, s.jetSeq); err != nil {
			t.Fatalf("Handle %s: %v", s.event.EventID, err)
		}
	}

	originalHash, err := store.StateHash(ctx)
	if err != nil {
		t.Fatalf("original state hash: %v", err)
	}
	originalCounts, err := store.Counts(ctx)
	if err != nil {
		t.Fatalf("original counts: %v", err)
	}
	if originalCounts.Events != 4 {
		t.Fatalf("original events count = %d, want 4", originalCounts.Events)
	}
	if originalCounts.Entities != 2 {
		t.Fatalf("original entities count = %d, want 2", originalCounts.Entities)
	}
	if originalCounts.ParkedEvents != 0 {
		t.Fatalf("original parked count = %d, want 0", originalCounts.ParkedEvents)
	}

	report, err := Run(ctx, store, js, Options{From: firstSeq, Until: lastSeq})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if report.StateHash != originalHash {
		t.Fatalf("state hash diverged after replay\n  original: %s\n  replay:   %s", originalHash, report.StateHash)
	}
	if report.Processed != 4 {
		t.Fatalf("replay processed = %d, want 4", report.Processed)
	}
	if report.Counts.Events != 4 {
		t.Fatalf("replay events count = %d, want 4", report.Counts.Events)
	}
	if report.Counts.Entities != 2 {
		t.Fatalf("replay entities count = %d, want 2", report.Counts.Entities)
	}
	if report.Counts.ParkedEvents != 0 {
		t.Fatalf("replay parked count = %d, want 0", report.Counts.ParkedEvents)
	}
}

func newReplayTestPool(t *testing.T, databaseURL string) *pgxpool.Pool {
	t.Helper()

	ctx := context.Background()
	adminPool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	defer adminPool.Close()

	schemaName := fmt.Sprintf("chronograph_replay_%s", strings.ReplaceAll(t.Name(), "/", "_"))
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

	if _, err := storage.ApplyMigrations(ctx, pool, "../../migrations"); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	return pool
}

func mustEvent(t *testing.T, entityID string, version int, status string) events.Event {
	t.Helper()
	event, err := events.NewRootEvent(
		"EntityChanged",
		"Asset",
		entityID,
		version,
		"replay-test",
		map[string]any{"status": status},
	)
	if err != nil {
		t.Fatalf("NewRootEvent: %v", err)
	}
	return event
}

func mustPublish(ctx context.Context, t *testing.T, js jetstream.JetStream, event events.Event) uint64 {
	t.Helper()
	subject, err := stream.SubjectFor(event)
	if err != nil {
		t.Fatalf("SubjectFor: %v", err)
	}
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ack, err := js.Publish(pubCtx, subject, data, jetstream.WithMsgID(event.EventID.String()))
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	return ack.Sequence
}
