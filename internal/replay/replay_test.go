package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/rules"
	"github.com/udaykr117/chronograph/internal/sre"
	"github.com/udaykr117/chronograph/internal/storage"
	"github.com/udaykr117/chronograph/internal/stream"
	"github.com/udaykr117/chronograph/internal/testutil"
	"github.com/udaykr117/chronograph/internal/worker"
)

func TestReplayReproducesStateHash(t *testing.T) {
	natsURL := os.Getenv("CHRONOGRAPH_NATS_URL")
	if natsURL == "" {
		t.Skip("set CHRONOGRAPH_NATS_URL to run replay integration test")
	}

	ctx := context.Background()
	pool := testutil.NewPool(t)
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

// TestReplayWithRulesIsDeterministic guards against the bug class where rule
// firings produce different state on replay than on the original processing.
// The cmd/chronograph replay command attaches rules; if a rule wrote
// non-deterministic data (random UUID into lineage, wall-clock timestamp,
// etc.) the state hash would diverge across runs. Two back-to-back replays
// must produce the same hash and the same rule_firings rows.
func TestReplayWithRulesIsDeterministic(t *testing.T) {
	natsURL := os.Getenv("CHRONOGRAPH_NATS_URL")
	if natsURL == "" {
		t.Skip("set CHRONOGRAPH_NATS_URL to run replay integration test")
	}

	ctx := context.Background()
	pool := testutil.NewPool(t)
	engine := rules.NewEngine(sre.SRERules()...)
	store := storage.NewProjectionStore(pool).WithRules(engine)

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
		t.Fatalf("publisher: %v", err)
	}
	if err := publisher.EnsureStream(ctx); err != nil {
		t.Fatalf("ensure stream: %v", err)
	}

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	svc := "rules-svc-" + suffix
	t.Cleanup(func() {
		ctx := context.Background()
		if s, err := js.Stream(ctx, stream.StreamName); err == nil {
			_ = s.Purge(ctx, jetstream.WithPurgeSubject(stream.SubjectRoot+".service."+svc))
		}
	})

	mk := func(eventType string, version int, payload map[string]any) events.Event {
		ev, err := events.NewRootEvent(eventType, "service", svc, version, "replay-rules-test", payload)
		if err != nil {
			t.Fatalf("event: %v", err)
		}
		return ev
	}

	// A 4-event sequence that exercises Assert (service_depends_on),
	// Derive (cascade_risk_detection), and Close (recovery_closes_triggers).
	seq := []events.Event{
		mk("ServiceRegistered", 1, map[string]any{"role": "demo", "status": "healthy", "depends_on": "anchor-" + suffix}),
		mk("HealthCheckFailed", 2, map[string]any{"status": "degraded", "consecutive_failures": 3}),
		mk("RetryStormDetected", 3, map[string]any{"status": "critical"}),
		mk("HealthCheckPassed", 4, map[string]any{"status": "healthy"}),
	}
	var first, last uint64
	for i, ev := range seq {
		seqNo := mustPublish(ctx, t, js, ev)
		if i == 0 {
			first = seqNo
		}
		last = seqNo
	}

	report1, err := Run(ctx, store, js, Options{From: first, Until: last})
	if err != nil {
		t.Fatalf("Run #1: %v", err)
	}
	report2, err := Run(ctx, store, js, Options{From: first, Until: last})
	if err != nil {
		t.Fatalf("Run #2: %v", err)
	}

	if report1.StateHash != report2.StateHash {
		t.Fatalf("state hash diverged across replays\n  #1: %s\n  #2: %s", report1.StateHash, report2.StateHash)
	}
	if report1.Counts.RuleFirings == 0 {
		t.Fatal("expected rule_firings to be populated by replay")
	}
	if report1.Counts.RuleFirings != report2.Counts.RuleFirings {
		t.Fatalf("rule_firings count diverged: #1=%d #2=%d", report1.Counts.RuleFirings, report2.Counts.RuleFirings)
	}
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
