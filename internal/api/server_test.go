package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/udaykr117/chronograph/internal/api"
	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/rules"
	"github.com/udaykr117/chronograph/internal/sre"
	"github.com/udaykr117/chronograph/internal/storage"
	"github.com/udaykr117/chronograph/internal/testutil"
)

// TestAPIEndToEnd seeds the SRE topology + an incident through the projection
// store with rules attached, then drives every M8 endpoint against the
// resulting state.
func TestAPIEndToEnd(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewPool(t)
	engine := rules.NewEngine(sre.SRERules()...)
	store := storage.NewProjectionStore(pool).WithRules(engine)

	jetSeq := uint64(1)
	apply := func(ev events.Event) {
		t.Helper()
		if _, err := store.ApplyEvent(ctx, ev, jetSeq); err != nil {
			t.Fatalf("ApplyEvent: %v", err)
		}
		jetSeq++
	}

	apply(mustEvent(t, "ServiceRegistered", "service", "postgres-main", 1, map[string]any{
		"role": "primary-database", "status": "healthy",
	}))
	apply(mustEvent(t, "ServiceRegistered", "service", "payment-api", 1, map[string]any{
		"role": "payment-processor", "status": "healthy", "depends_on": "postgres-main",
	}))
	apply(mustEvent(t, "ServiceRegistered", "service", "queue-worker", 1, map[string]any{
		"role": "async-processor", "status": "healthy", "depends_on": "payment-api",
	}))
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
	retryStorm := mustEvent(t, "RetryStormDetected", "service", "payment-api", 4, map[string]any{
		"status": "critical", "retries_per_second": 847,
	})
	apply(retryStorm)
	retryStormTime := retryStorm.OccurredAt
	apply(mustEvent(t, "HealthCheckPassed", "service", "payment-api", 5, map[string]any{
		"status": "healthy",
	}))

	// Drain the outbox in-process: rule 5 wrote one derived CascadeRiskDetected
	// event when HealthCheckFailed v3 fired. Apply it manually so the projection
	// writes the event_lineage row (apply-time lineage semantics).
	drainOutbox(t, ctx, pool, store, &jetSeq)

	srv := api.NewServer(pool)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	t.Run("GET /healthz", func(t *testing.T) {
		var got map[string]any
		doJSON(t, ts.URL+"/healthz", &got)
		if got["status"] != "ok" {
			t.Fatalf("status = %v, want ok", got["status"])
		}
		// Per-component check: postgres must report ok with a latency ms.
		checks, _ := got["checks"].(map[string]any)
		if checks == nil {
			t.Fatalf("missing checks map: %+v", got)
		}
		pg, _ := checks["postgres"].(map[string]any)
		if pg == nil {
			t.Fatalf("missing postgres check: %+v", checks)
		}
		if pg["status"] != "ok" {
			t.Fatalf("postgres status = %v, want ok", pg["status"])
		}
	})

	t.Run("GET /entities/{id}", func(t *testing.T) {
		var got storage.EntityView
		doJSON(t, ts.URL+"/entities/payment-api", &got)
		if got.Version != 5 {
			t.Fatalf("version = %d, want 5", got.Version)
		}
		if got.State["status"] != "healthy" {
			t.Fatalf("status = %v, want healthy", got.State["status"])
		}
		if got.State["role"] != "payment-processor" {
			t.Fatalf("role = %v, want payment-processor (merge must preserve)", got.State["role"])
		}
	})

	t.Run("GET /entities/{id} 404", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/entities/does-not-exist")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", resp.StatusCode)
		}
	})

	t.Run("GET /entities/{id}/at", func(t *testing.T) {
		atV3 := failV3.OccurredAt.UTC().Format(time.RFC3339Nano)
		var got storage.EntityAtView
		doJSON(t, ts.URL+"/entities/payment-api/at?ts="+atV3, &got)
		if got.Version != 3 {
			t.Fatalf("version = %d, want 3", got.Version)
		}
		if got.State["status"] != "degraded" {
			t.Fatalf("status = %v, want degraded (at v=3)", got.State["status"])
		}
	})

	t.Run("GET /entities/{id}/diff", func(t *testing.T) {
		earliest := time.Now().UTC().Add(-1 * time.Hour).Format(time.RFC3339)
		latest := time.Now().UTC().Add(1 * time.Hour).Format(time.RFC3339)
		var got storage.EntityDiffView
		doJSON(t, ts.URL+"/entities/payment-api/diff?from="+earliest+"&to="+latest, &got)
		if got.ToVersion != 5 {
			t.Fatalf("to_version = %d, want 5", got.ToVersion)
		}
		if len(got.EventsBetween) != 5 {
			t.Fatalf("events_between count = %d, want 5", len(got.EventsBetween))
		}
	})

	t.Run("GET /entities/{id}/causal-chain", func(t *testing.T) {
		var got storage.CausalChainView
		doJSON(t, ts.URL+"/entities/payment-api/causal-chain?depth=3", &got)
		if len(got.Nodes) == 0 {
			t.Fatal("expected at least one event in chain")
		}
		// Every node in payment-api's chain should be on payment-api itself
		// or a derivation source (rule 5 doesn't write back to payment-api).
		for _, n := range got.Nodes {
			if n.Depth == 0 && n.EntityID != "payment-api" {
				t.Fatalf("depth-0 node entity = %s, want payment-api", n.EntityID)
			}
		}
	})

	t.Run("GET /entities/{id}/downstream now (after recovery)", func(t *testing.T) {
		var got storage.DownstreamView
		doJSON(t, ts.URL+"/entities/postgres-main/downstream?relationship=triggers&depth=3", &got)
		// At "now", HealthCheckPassed has fired and closed the
		// payment-api -> queue-worker triggers edge. Only the
		// postgres-main -> payment-api edge remains active.
		seen := map[string]int{}
		for _, e := range got.Edges {
			seen[e.From+"->"+e.To] = e.Depth
		}
		if seen["postgres-main->payment-api"] != 1 {
			t.Fatalf("postgres-main->payment-api depth = %d, want 1\nedges:\n%s", seen["postgres-main->payment-api"], dumpEdges(got.Edges))
		}
		if _, present := seen["payment-api->queue-worker"]; present {
			t.Fatalf("payment-api->queue-worker should be closed by now\nedges:\n%s", dumpEdges(got.Edges))
		}
	})

	t.Run("GET /entities/{id}/downstream ts=mid-incident (before recovery)", func(t *testing.T) {
		// Point-in-time query: at the moment RetryStormDetected fired on
		// payment-api, the triggers edge to queue-worker existed and the
		// HealthCheckPassed recovery hadn't happened yet. M9's temporal
		// filter should surface both hops of the chain.
		atTS := retryStormTime.UTC().Add(1 * time.Millisecond).Format(time.RFC3339Nano)
		var got storage.DownstreamView
		doJSON(t, ts.URL+"/entities/postgres-main/downstream?relationship=triggers&depth=3&ts="+atTS, &got)
		seen := map[string]int{}
		for _, e := range got.Edges {
			seen[e.From+"->"+e.To] = e.Depth
		}
		if seen["postgres-main->payment-api"] != 1 {
			t.Fatalf("postgres-main->payment-api depth = %d, want 1\nedges:\n%s", seen["postgres-main->payment-api"], dumpEdges(got.Edges))
		}
		if seen["payment-api->queue-worker"] != 2 {
			t.Fatalf("payment-api->queue-worker depth = %d, want 2 (point-in-time)\nedges:\n%s", seen["payment-api->queue-worker"], dumpEdges(got.Edges))
		}
	})

	t.Run("GET /entities/{id}/context (payment-api)", func(t *testing.T) {
		var got storage.ContextView
		doJSON(t, ts.URL+"/entities/payment-api/context", &got)

		if got.Version != 5 {
			t.Fatalf("version = %d, want 5", got.Version)
		}
		if got.LiveState["role"] != "payment-processor" {
			t.Fatalf("role = %v, want payment-processor", got.LiveState["role"])
		}
		// Outgoing edges: payment-api depends_on postgres-main.
		// The triggers edge to queue-worker is closed (HealthCheckPassed fired),
		// so it should not appear in current-time relationships.
		if !contains(got.Relationships["depends_on"], "postgres-main") {
			t.Fatalf("missing depends_on postgres-main\ngot: %+v", got.Relationships)
		}
		if contains(got.Relationships["triggers"], "queue-worker") {
			t.Fatalf("triggers->queue-worker should be closed at now\ngot: %+v", got.Relationships)
		}
		// Incoming edges: queue-worker depends_on payment-api — still active.
		// The test scope only seeds 3 services, so gateway/monitors aren't
		// part of this fixture.
		if !contains(got.ReferencedBy["depends_on"], "queue-worker") {
			t.Fatalf("missing referenced_by depends_on queue-worker\ngot: %+v", got.ReferencedBy)
		}
		// recent_events should include all 5 events on payment-api.
		if len(got.RecentEvents) != 5 {
			t.Fatalf("recent_events count = %d, want 5", len(got.RecentEvents))
		}
		// rule_fired: cascade_risk_detection (HealthCheckFailed v3 caused
		// the derived CascadeRiskDetected event).
		if !contains(got.RulesFired, "cascade_risk_detection") {
			t.Fatalf("rules_fired missing cascade_risk_detection\ngot: %v", got.RulesFired)
		}
	})

	t.Run("GET /entities/{id}/context ts=mid-incident", func(t *testing.T) {
		atTS := retryStormTime.UTC().Add(1 * time.Millisecond).Format(time.RFC3339Nano)
		var got storage.ContextView
		doJSON(t, ts.URL+"/entities/payment-api/context?ts="+atTS, &got)
		// At the moment of RetryStormDetected, the triggers edge to
		// queue-worker is still active.
		if !contains(got.Relationships["triggers"], "queue-worker") {
			t.Fatalf("triggers->queue-worker should be active at incident time\ngot: %+v", got.Relationships)
		}
	})

	t.Run("GET /entities/{id}/context 404", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/entities/does-not-exist/context")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", resp.StatusCode)
		}
	})

	t.Run("GET /search?event_type=", func(t *testing.T) {
		var got storage.SearchResult
		doJSON(t, ts.URL+"/search?event_type=HealthCheckFailed", &got)
		if got.Count != 2 {
			t.Fatalf("search count = %d, want 2", got.Count)
		}
		for _, ev := range got.Events {
			if ev.EventType != "HealthCheckFailed" {
				t.Fatalf("got non-matching event_type %q", ev.EventType)
			}
		}
	})

	t.Run("GET /search missing filter", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/search")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", resp.StatusCode)
		}
	})

	t.Run("GET /graph (live)", func(t *testing.T) {
		var got storage.GraphView
		doJSON(t, ts.URL+"/graph", &got)
		// 3 entities seeded: postgres-main, payment-api, queue-worker.
		ids := map[string]bool{}
		for _, n := range got.Nodes {
			ids[n.EntityID] = true
		}
		for _, want := range []string{"postgres-main", "payment-api", "queue-worker"} {
			if !ids[want] {
				t.Fatalf("missing node %q\ngot: %v", want, ids)
			}
		}
		// At "now" the triggers edge payment-api->queue-worker is closed by
		// HealthCheckPassed. depends_on edges + the postgres->payment triggers
		// edge remain. Check the closed edge is gone.
		for _, e := range got.Edges {
			if e.From == "payment-api" && e.To == "queue-worker" && e.Relationship == "triggers" && e.ValidTo == nil {
				t.Fatalf("triggers payment-api->queue-worker should be closed at now\nedge: %+v", e)
			}
		}
	})

	t.Run("GET /graph?ts=mid-incident", func(t *testing.T) {
		atTS := retryStormTime.UTC().Add(1 * time.Millisecond).Format(time.RFC3339Nano)
		var got storage.GraphView
		doJSON(t, ts.URL+"/graph?ts="+atTS, &got)
		// At incident time the triggers edge is still open.
		found := false
		for _, e := range got.Edges {
			if e.From == "payment-api" && e.To == "queue-worker" && e.Relationship == "triggers" {
				found = true
			}
		}
		if !found {
			t.Fatal("triggers payment-api->queue-worker should be present at incident time")
		}
		// payment-api at incident time should be at version >= 4 (the storm
		// landed at v4; recovery v5 happens later).
		for _, n := range got.Nodes {
			if n.EntityID == "payment-api" && n.Version < 4 {
				t.Fatalf("payment-api version at mid-incident = %d, want >= 4", n.Version)
			}
		}
	})

	t.Run("GET /graph?ts=invalid", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/graph?ts=not-a-time")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", resp.StatusCode)
		}
	})

	t.Run("GET /healthz reports 503 when db is down", func(t *testing.T) {
		// Spin up a fresh server backed by a pool pointed at a closed port.
		// Existing `ts` server stays healthy for the rest of the suite.
		badCfg, _ := pgxpool.ParseConfig("postgres://nobody@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
		badPool, _ := pgxpool.NewWithConfig(ctx, badCfg)
		defer badPool.Close()
		badSrv := api.NewServer(badPool)
		badTs := httptest.NewServer(badSrv.Handler())
		defer badTs.Close()

		resp, err := http.Get(badTs.URL + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", resp.StatusCode)
		}
		var got map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&got)
		if got["status"] != "degraded" {
			t.Fatalf("status = %v, want degraded", got["status"])
		}
	})

	t.Run("GET /timeline", func(t *testing.T) {
		var got storage.TimelineView
		doJSON(t, ts.URL+"/timeline", &got)
		if got.Count < 7 {
			// 7 originals + at least one derived from rule firing.
			t.Fatalf("timeline count = %d, want >= 7", got.Count)
		}
		if len(got.Markers) != got.Count {
			t.Fatalf("markers = %d, want %d (count)", len(got.Markers), got.Count)
		}
		if !got.First.Before(got.Last) && !got.First.Equal(got.Last) {
			t.Fatalf("first %s should be <= last %s", got.First, got.Last)
		}
		// Markers should be chronological.
		for i := 1; i < len(got.Markers); i++ {
			if got.Markers[i].Timestamp.Before(got.Markers[i-1].Timestamp) {
				t.Fatalf("markers not sorted at i=%d: %s before %s", i, got.Markers[i].Timestamp, got.Markers[i-1].Timestamp)
			}
		}
	})
}

func doJSON(t *testing.T, url string, dst any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET %s status = %d body=%s", url, resp.StatusCode, string(body))
	}
	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
}

func contains(slice []string, want string) bool {
	for _, s := range slice {
		if s == want {
			return true
		}
	}
	return false
}

func dumpEdges(edges []storage.DownstreamEdge) string {
	var lines []string
	for _, e := range edges {
		lines = append(lines, fmt.Sprintf("  d=%d %s -[%s]-> %s (conf=%.3f)", e.Depth, e.From, e.Relationship, e.To, e.Confidence))
	}
	sort.Strings(lines)
	return joinLines(lines)
}

func joinLines(lines []string) string {
	out := ""
	for _, l := range lines {
		out += l + "\n"
	}
	return out
}

func drainOutbox(t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *storage.ProjectionStore, jetSeq *uint64) {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT event FROM outbox WHERE published_at IS NULL ORDER BY created_at`)
	if err != nil {
		t.Fatalf("query outbox: %v", err)
	}
	defer rows.Close()
	var pending [][]byte
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatalf("scan outbox: %v", err)
		}
		pending = append(pending, raw)
	}
	for _, raw := range pending {
		var ev events.Event
		if err := json.Unmarshal(raw, &ev); err != nil {
			t.Fatalf("decode outbox event: %v", err)
		}
		if _, err := store.ApplyEvent(ctx, ev, *jetSeq); err != nil {
			t.Fatalf("apply outbox event: %v", err)
		}
		*jetSeq++
	}
}

func mustEvent(t *testing.T, eventType, entityType, entityID string, version int, payload map[string]any) events.Event {
	t.Helper()
	ev, err := events.NewRootEvent(eventType, entityType, entityID, version, "api-test", payload)
	if err != nil {
		t.Fatalf("NewRootEvent: %v", err)
	}
	return ev
}

