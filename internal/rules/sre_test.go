package rules_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/rules"
	"github.com/udaykr117/chronograph/internal/storage"
)

// TestSRERulesProduceEdgesAndLineage drives the SRE seed sequence through the
// projection store with rules attached and asserts the typed graph + lineage
// rows reflect the expected causal chain.
func TestSRERulesProduceEdgesAndLineage(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("set DATABASE_URL to run rules integration tests")
	}

	ctx := context.Background()
	pool := newRulesTestPool(t, databaseURL)
	engine := rules.NewEngine(rules.SRERules()...)
	store := storage.NewProjectionStore(pool).WithRules(engine)

	jetSeq := uint64(1)
	apply := func(ev events.Event) {
		t.Helper()
		if _, err := store.ApplyEvent(ctx, ev, jetSeq); err != nil {
			t.Fatalf("ApplyEvent %s/%s v%d: %v", ev.EntityType, ev.EntityID, ev.Version, err)
		}
		jetSeq++
	}

	// Topology
	apply(mustEvent(t, "ServiceRegistered", "service", "postgres-main", 1, map[string]any{
		"role": "primary-database", "status": "healthy",
	}))
	apply(mustEvent(t, "ServiceRegistered", "service", "payment-api", 1, map[string]any{
		"role": "payment-processor", "status": "healthy", "depends_on": "postgres-main",
	}))
	apply(mustEvent(t, "ServiceRegistered", "service", "auth-api", 1, map[string]any{
		"role": "authentication", "status": "healthy", "depends_on": "postgres-main",
	}))
	apply(mustEvent(t, "ServiceRegistered", "service", "gateway", 1, map[string]any{
		"role": "api-gateway", "status": "healthy",
		"monitors": []string{"payment-api", "auth-api"},
	}))
	apply(mustEvent(t, "ServiceRegistered", "service", "queue-worker", 1, map[string]any{
		"role": "async-processor", "status": "healthy", "depends_on": "payment-api",
	}))

	// Incident
	apply(mustEvent(t, "MetricThresholdBreached", "service", "postgres-main", 2, map[string]any{
		"status": "degraded", "metric": "p99_query_latency_ms", "value": 4200, "threshold": 500,
	}))
	apply(mustEvent(t, "HealthCheckFailed", "service", "payment-api", 2, map[string]any{
		"status": "degraded", "check": "db_connection",
	}))
	failV3 := mustEvent(t, "HealthCheckFailed", "service", "payment-api", 3, map[string]any{
		"status": "degraded", "check": "db_connection", "consecutive_failures": 3,
	})
	apply(failV3)
	apply(mustEvent(t, "RetryStormDetected", "service", "payment-api", 4, map[string]any{
		"status": "critical", "retries_per_second": 847,
	}))

	// Assertions
	edges := readEdges(t, pool)

	mustHaveEdge(t, edges, "payment-api", "postgres-main", "depends_on")
	mustHaveEdge(t, edges, "auth-api", "postgres-main", "depends_on")
	mustHaveEdge(t, edges, "queue-worker", "payment-api", "depends_on")
	mustHaveEdge(t, edges, "gateway", "payment-api", "monitors")
	mustHaveEdge(t, edges, "gateway", "auth-api", "monitors")
	mustHaveEdge(t, edges, "postgres-main", "payment-api", "triggers")
	mustHaveEdge(t, edges, "postgres-main", "auth-api", "triggers")
	mustHaveEdge(t, edges, "payment-api", "queue-worker", "triggers")

	// Outbox should have the derived CascadeRiskDetected event with DerivedBy + CausationID set.
	var outboxCount int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM outbox WHERE published_at IS NULL
	`).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("outbox unpublished count = %d, want 1", outboxCount)
	}

	var rawEvent []byte
	if err := pool.QueryRow(ctx, `
		SELECT event FROM outbox LIMIT 1
	`).Scan(&rawEvent); err != nil {
		t.Fatalf("read outbox event: %v", err)
	}
	var derived events.Event
	if err := json.Unmarshal(rawEvent, &derived); err != nil {
		t.Fatalf("decode outbox event: %v", err)
	}
	if derived.EventType != "CascadeRiskDetected" {
		t.Fatalf("derived event type = %q, want CascadeRiskDetected", derived.EventType)
	}
	if derived.EntityType != "incident" {
		t.Fatalf("derived entity type = %q, want incident", derived.EntityType)
	}
	if !strings.HasPrefix(derived.EntityID, "incident-") {
		t.Fatalf("derived entity id = %q, want incident-* prefix", derived.EntityID)
	}
	if derived.CausationID == nil || *derived.CausationID != failV3.EventID {
		t.Fatalf("derived causation_id = %v, want %s", derived.CausationID, failV3.EventID)
	}
	if derived.DerivedBy != "cascade_risk_detection" {
		t.Fatalf("derived derived_by = %q, want cascade_risk_detection", derived.DerivedBy)
	}

	// Simulate the outbox publisher + worker re-applying the derived event.
	// This is what populates event_lineage in production.
	apply(derived)

	var lineageRule, causeID, effectID string
	if err := pool.QueryRow(ctx, `
		SELECT cause_event_id::text, effect_event_id::text, rule_name
		FROM event_lineage
		LIMIT 1
	`).Scan(&causeID, &effectID, &lineageRule); err != nil {
		t.Fatalf("query lineage after apply: %v", err)
	}
	if lineageRule != "cascade_risk_detection" {
		t.Fatalf("lineage rule = %q, want cascade_risk_detection", lineageRule)
	}
	if causeID != failV3.EventID.String() {
		t.Fatalf("lineage cause = %s, want %s", causeID, failV3.EventID)
	}
	if effectID != derived.EventID.String() {
		t.Fatalf("lineage effect = %s, want %s (must match the applied derived event)", effectID, derived.EventID)
	}
}

func mustEvent(t *testing.T, eventType, entityType, entityID string, version int, payload map[string]any) events.Event {
	t.Helper()
	ev, err := events.NewRootEvent(eventType, entityType, entityID, version, "rules-test", payload)
	if err != nil {
		t.Fatalf("NewRootEvent: %v", err)
	}
	return ev
}

type edgeRow struct {
	From, To, Rel string
	Confidence    float64
	Support       int
}

func readEdges(t *testing.T, pool *pgxpool.Pool) []edgeRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT from_id, to_id, relationship, confidence, support_count
		FROM edges
		WHERE valid_to IS NULL
		ORDER BY from_id, to_id, relationship
	`)
	if err != nil {
		t.Fatalf("query edges: %v", err)
	}
	defer rows.Close()
	var out []edgeRow
	for rows.Next() {
		var r edgeRow
		if err := rows.Scan(&r.From, &r.To, &r.Rel, &r.Confidence, &r.Support); err != nil {
			t.Fatalf("scan edge: %v", err)
		}
		out = append(out, r)
	}
	return out
}

func mustHaveEdge(t *testing.T, edges []edgeRow, from, to, rel string) {
	t.Helper()
	for _, e := range edges {
		if e.From == from && e.To == to && e.Rel == rel {
			return
		}
	}
	t.Fatalf("missing edge %s -[%s]-> %s\nhave:\n%s", from, rel, to, formatEdges(edges))
}

func formatEdges(edges []edgeRow) string {
	var lines []string
	for _, e := range edges {
		lines = append(lines, fmt.Sprintf("  %s -[%s]-> %s  (conf=%.3f, support=%d)", e.From, e.Rel, e.To, e.Confidence, e.Support))
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

func newRulesTestPool(t *testing.T, databaseURL string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()

	adminPool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	defer adminPool.Close()

	schemaName := fmt.Sprintf("chronograph_rules_%d", time.Now().UnixNano())
	if _, err := adminPool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName)); err != nil {
		t.Fatalf("drop schema: %v", err)
	}
	if _, err := adminPool.Exec(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schemaName)); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminPool.Exec(context.Background(), fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName))
	})

	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatalf("parse db url: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schemaName

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect schema: %v", err)
	}
	t.Cleanup(pool.Close)

	migrationFiles, err := filepath.Glob("../../migrations/*.up.sql")
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	sort.Strings(migrationFiles)
	for _, path := range migrationFiles {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if _, err := pool.Exec(ctx, string(raw)); err != nil {
			t.Fatalf("apply %s: %v", path, err)
		}
	}

	return pool
}
