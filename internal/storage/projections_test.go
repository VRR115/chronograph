package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/udaykr117/chronograph/internal/events"
)

func TestApplyEventRequiresInitializedStore(t *testing.T) {
	event := newTestEvent(t, "asset-1", 1, "created")

	if _, err := (*ProjectionStore)(nil).ApplyEvent(context.Background(), event, 1); err == nil {
		t.Fatal("ApplyEvent returned nil error for nil store")
	}

	store := NewProjectionStore(nil)
	if _, err := store.ApplyEvent(context.Background(), event, 1); err == nil {
		t.Fatal("ApplyEvent returned nil error for nil pool")
	}
}

func TestApplyEventRequiresJetSeq(t *testing.T) {
	store := newTestStore(t)
	event := newTestEvent(t, "asset-1", 1, "created")

	if _, err := store.ApplyEvent(context.Background(), event, 0); err == nil {
		t.Fatal("ApplyEvent returned nil error for zero jet sequence")
	}
}

func TestApplyEventProjectsEventAndEntity(t *testing.T) {
	store := newTestStore(t)
	event := newTestEvent(t, "asset-1", 1, "created")

	result, err := store.ApplyEvent(context.Background(), event, 11)
	if err != nil {
		t.Fatalf("ApplyEvent returned error: %v", err)
	}
	assertStatus(t, result, ApplyStatusApplied)

	assertCount(t, store.pool, "processed_events", 1)
	assertCount(t, store.pool, "events", 1)

	var entityID string
	var version int
	var state string
	var lastEventID string
	err = store.pool.QueryRow(context.Background(), `
		SELECT entity_id, version, state->>'status', last_event_id::text
		FROM entities
		WHERE entity_id = $1
	`, event.EntityID).Scan(&entityID, &version, &state, &lastEventID)
	if err != nil {
		t.Fatalf("query entity projection: %v", err)
	}
	if entityID != event.EntityID {
		t.Fatalf("entity id = %q, want %q", entityID, event.EntityID)
	}
	if version != event.Version {
		t.Fatalf("version = %d, want %d", version, event.Version)
	}
	if state != "created" {
		t.Fatalf("state = %q, want %q", state, "created")
	}
	if lastEventID != event.EventID.String() {
		t.Fatalf("last event id = %q, want %q", lastEventID, event.EventID.String())
	}
}

func TestApplyEventDuplicateIsNoOp(t *testing.T) {
	store := newTestStore(t)
	event := newTestEvent(t, "asset-1", 1, "created")

	if _, err := store.ApplyEvent(context.Background(), event, 11); err != nil {
		t.Fatalf("ApplyEvent first call returned error: %v", err)
	}

	result, err := store.ApplyEvent(context.Background(), event, 12)
	if err != nil {
		t.Fatalf("ApplyEvent duplicate call returned error: %v", err)
	}
	assertStatus(t, result, ApplyStatusDuplicate)

	assertCount(t, store.pool, "processed_events", 1)
	assertCount(t, store.pool, "events", 1)
	assertCount(t, store.pool, "entities", 1)
}

func TestApplyEventUpdatesExistingEntity(t *testing.T) {
	store := newTestStore(t)
	first := newTestEvent(t, "asset-1", 1, "created")
	second := newTestEvent(t, "asset-1", 2, "updated")

	if _, err := store.ApplyEvent(context.Background(), first, 11); err != nil {
		t.Fatalf("ApplyEvent first call returned error: %v", err)
	}
	result, err := store.ApplyEvent(context.Background(), second, 12)
	if err != nil {
		t.Fatalf("ApplyEvent second call returned error: %v", err)
	}
	assertStatus(t, result, ApplyStatusApplied)

	assertCount(t, store.pool, "processed_events", 2)
	assertCount(t, store.pool, "events", 2)
	assertCount(t, store.pool, "entities", 1)

	var version int
	var state string
	var lastEventID string
	err = store.pool.QueryRow(context.Background(), `
		SELECT version, state->>'status', last_event_id::text
		FROM entities
		WHERE entity_id = $1
	`, second.EntityID).Scan(&version, &state, &lastEventID)
	if err != nil {
		t.Fatalf("query entity projection: %v", err)
	}
	if version != second.Version {
		t.Fatalf("version = %d, want %d", version, second.Version)
	}
	if state != "updated" {
		t.Fatalf("state = %q, want %q", state, "updated")
	}
	if lastEventID != second.EventID.String() {
		t.Fatalf("last event id = %q, want %q", lastEventID, second.EventID.String())
	}
}

func TestApplyEventParksFutureVersion(t *testing.T) {
	store := newTestStore(t)
	first := newTestEvent(t, "asset-1", 1, "created")
	future := newTestEvent(t, "asset-1", 3, "future")

	if _, err := store.ApplyEvent(context.Background(), first, 11); err != nil {
		t.Fatalf("ApplyEvent first call returned error: %v", err)
	}
	result, err := store.ApplyEvent(context.Background(), future, 12)
	if err != nil {
		t.Fatalf("ApplyEvent future call returned error: %v", err)
	}
	assertStatus(t, result, ApplyStatusParked)

	assertCount(t, store.pool, "processed_events", 2)
	assertCount(t, store.pool, "events", 1)
	assertCount(t, store.pool, "entities", 1)
	assertCount(t, store.pool, "parked_events", 1)
	assertParkedEvent(t, store.pool, future.EventID.String(), 2, 3, "future_gap")
	assertEntityState(t, store.pool, "asset-1", 1, "created", false)
}

func TestApplyEventRecordsStaleVersionAsConflict(t *testing.T) {
	store := newTestStore(t)
	first := newTestEvent(t, "asset-1", 1, "created")
	second := newTestEvent(t, "asset-1", 2, "updated")
	stale := newTestEvent(t, "asset-1", 1, "stale")

	if _, err := store.ApplyEvent(context.Background(), first, 11); err != nil {
		t.Fatalf("ApplyEvent first call returned error: %v", err)
	}
	if _, err := store.ApplyEvent(context.Background(), second, 12); err != nil {
		t.Fatalf("ApplyEvent second call returned error: %v", err)
	}
	result, err := store.ApplyEvent(context.Background(), stale, 13)
	if err != nil {
		t.Fatalf("ApplyEvent stale call returned error: %v", err)
	}
	assertStatus(t, result, ApplyStatusStale)

	assertCount(t, store.pool, "processed_events", 3)
	assertCount(t, store.pool, "events", 2)
	assertCount(t, store.pool, "entities", 1)
	assertCount(t, store.pool, "parked_events", 0)
	assertCount(t, store.pool, "conflict_events", 1)
	assertConflictEvent(t, store.pool, "asset-1", 1, first.EventID.String(), stale.EventID.String())
	assertEntityState(t, store.pool, "asset-1", 2, "updated", false)
}

func TestApplyEventRecordsSameVersionConflict(t *testing.T) {
	store := newTestStore(t)
	first := newTestEvent(t, "asset-1", 1, "created")
	conflicting := newTestEvent(t, "asset-1", 1, "conflicting")

	if _, err := store.ApplyEvent(context.Background(), first, 11); err != nil {
		t.Fatalf("ApplyEvent first call returned error: %v", err)
	}
	result, err := store.ApplyEvent(context.Background(), conflicting, 12)
	if err != nil {
		t.Fatalf("ApplyEvent conflicting call returned error: %v", err)
	}
	assertStatus(t, result, ApplyStatusConflict)

	assertCount(t, store.pool, "processed_events", 2)
	assertCount(t, store.pool, "events", 1)
	assertCount(t, store.pool, "entities", 1)
	assertCount(t, store.pool, "conflict_events", 1)
	assertConflictEvent(t, store.pool, "asset-1", 1, first.EventID.String(), conflicting.EventID.String())
	assertEntityState(t, store.pool, "asset-1", 1, "created", true)
}

func TestApplyEventParkedAndConflictOutcomesAreIdempotent(t *testing.T) {
	store := newTestStore(t)
	first := newTestEvent(t, "asset-1", 1, "created")
	future := newTestEvent(t, "asset-1", 3, "future")
	conflicting := newTestEvent(t, "asset-1", 1, "conflicting")

	if _, err := store.ApplyEvent(context.Background(), first, 11); err != nil {
		t.Fatalf("ApplyEvent first call returned error: %v", err)
	}
	if _, err := store.ApplyEvent(context.Background(), future, 12); err != nil {
		t.Fatalf("ApplyEvent future call returned error: %v", err)
	}
	result, err := store.ApplyEvent(context.Background(), future, 13)
	if err != nil {
		t.Fatalf("ApplyEvent future duplicate call returned error: %v", err)
	}
	assertStatus(t, result, ApplyStatusDuplicate)

	if _, err := store.ApplyEvent(context.Background(), conflicting, 14); err != nil {
		t.Fatalf("ApplyEvent conflicting call returned error: %v", err)
	}
	result, err = store.ApplyEvent(context.Background(), conflicting, 15)
	if err != nil {
		t.Fatalf("ApplyEvent conflict duplicate call returned error: %v", err)
	}
	assertStatus(t, result, ApplyStatusDuplicate)

	assertCount(t, store.pool, "parked_events", 1)
	assertCount(t, store.pool, "conflict_events", 1)
}

func TestApplyEventReleasesParkedAfterGapFills(t *testing.T) {
	store := newTestStore(t)
	first := newTestEvent(t, "asset-1", 1, "created")
	second := newTestEvent(t, "asset-1", 2, "updated")
	third := newTestEvent(t, "asset-1", 3, "finalized")

	if _, err := store.ApplyEvent(context.Background(), first, 11); err != nil {
		t.Fatalf("ApplyEvent first call returned error: %v", err)
	}
	if _, err := store.ApplyEvent(context.Background(), third, 13); err != nil {
		t.Fatalf("ApplyEvent third call returned error: %v", err)
	}
	assertCount(t, store.pool, "parked_events", 1)
	assertEntityState(t, store.pool, "asset-1", 1, "created", false)

	result, err := store.ApplyEvent(context.Background(), second, 12)
	if err != nil {
		t.Fatalf("ApplyEvent second call returned error: %v", err)
	}
	assertStatus(t, result, ApplyStatusApplied)

	assertCount(t, store.pool, "parked_events", 0)
	assertCount(t, store.pool, "events", 3)
	assertCount(t, store.pool, "entities", 1)
	assertEntityState(t, store.pool, "asset-1", 3, "finalized", false)

	var thirdJetSeq int64
	err = store.pool.QueryRow(context.Background(), `
		SELECT jet_seq FROM events WHERE event_id = $1
	`, third.EventID).Scan(&thirdJetSeq)
	if err != nil {
		t.Fatalf("query third event jet_seq: %v", err)
	}
	if thirdJetSeq != 13 {
		t.Fatalf("third event jet_seq = %d, want 13", thirdJetSeq)
	}
}

func TestRelationshipTypesAreSeeded(t *testing.T) {
	store := newTestStore(t)

	for _, relationship := range []string{"controls", "triggers", "feeds", "monitors", "depends_on"} {
		var exists bool
		err := store.pool.QueryRow(context.Background(), `
			SELECT EXISTS (
				SELECT 1
				FROM relationship_types
				WHERE name = $1
			)
		`, relationship).Scan(&exists)
		if err != nil {
			t.Fatalf("query relationship type %q: %v", relationship, err)
		}
		if !exists {
			t.Fatalf("relationship type %q was not seeded", relationship)
		}
	}
}

func TestEdgesRejectUnknownRelationshipType(t *testing.T) {
	store := newTestStore(t)

	_, err := store.pool.Exec(context.Background(), `
		INSERT INTO edges (
			edge_id,
			from_id,
			to_id,
			relationship,
			valid_from
		)
		VALUES (
			gen_random_uuid(),
			'entity-a',
			'entity-b',
			'unknown_relationship',
			now()
		)
	`)
	if err == nil {
		t.Fatal("insert edge with unknown relationship returned nil error")
	}
}

func TestEdgesAllowOneActiveRelationshipPerPairAndType(t *testing.T) {
	store := newTestStore(t)

	_, err := store.pool.Exec(context.Background(), `
		INSERT INTO edges (
			edge_id,
			from_id,
			to_id,
			relationship,
			valid_from
		)
		VALUES (
			gen_random_uuid(),
			'entity-a',
			'entity-b',
			'controls',
			now()
		)
	`)
	if err != nil {
		t.Fatalf("insert active edge: %v", err)
	}

	_, err = store.pool.Exec(context.Background(), `
		INSERT INTO edges (
			edge_id,
			from_id,
			to_id,
			relationship,
			valid_from
		)
		VALUES (
			gen_random_uuid(),
			'entity-a',
			'entity-b',
			'controls',
			now()
		)
	`)
	if err == nil {
		t.Fatal("insert duplicate active edge returned nil error")
	}

	if _, err := store.pool.Exec(context.Background(), `
		UPDATE edges
		SET valid_to = now()
		WHERE from_id = 'entity-a'
			AND to_id = 'entity-b'
			AND relationship = 'controls'
	`); err != nil {
		t.Fatalf("close active edge: %v", err)
	}

	_, err = store.pool.Exec(context.Background(), `
		INSERT INTO edges (
			edge_id,
			from_id,
			to_id,
			relationship,
			valid_from
		)
		VALUES (
			gen_random_uuid(),
			'entity-a',
			'entity-b',
			'controls',
			now()
		)
	`)
	if err != nil {
		t.Fatalf("insert reopened edge: %v", err)
	}
}

func newTestStore(t *testing.T) *ProjectionStore {
	t.Helper()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("set DATABASE_URL to run storage integration tests")
	}

	ctx := context.Background()
	adminPool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	defer adminPool.Close()

	schemaName := fmt.Sprintf("chronograph_test_%s", strings.ReplaceAll(t.Name(), "/", "_"))
	_, err = adminPool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName))
	if err != nil {
		t.Fatalf("drop test schema: %v", err)
	}
	_, err = adminPool.Exec(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schemaName))
	if err != nil {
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

	migrationFiles, err := filepath.Glob("../../migrations/*.up.sql")
	if err != nil {
		t.Fatalf("list migrations: %v", err)
	}
	sort.Strings(migrationFiles)
	for _, path := range migrationFiles {
		migration, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read migration %s: %v", path, err)
		}
		if _, err := pool.Exec(ctx, string(migration)); err != nil {
			t.Fatalf("apply migration %s: %v", path, err)
		}
	}

	return NewProjectionStore(pool)
}

func newTestEvent(t *testing.T, entityID string, version int, status string) events.Event {
	t.Helper()

	event, err := events.NewRootEvent(
		"EntityChanged",
		"Asset",
		entityID,
		version,
		"test-run",
		map[string]any{"status": status},
	)
	if err != nil {
		t.Fatalf("NewRootEvent returned error: %v", err)
	}
	return event
}

func assertCount(t *testing.T, pool *pgxpool.Pool, table string, want int) {
	t.Helper()

	var got int
	if err := pool.QueryRow(context.Background(), fmt.Sprintf("SELECT count(*) FROM %s", table)).Scan(&got); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	if got != want {
		t.Fatalf("%s count = %d, want %d", table, got, want)
	}
}

func assertStatus(t *testing.T, result ApplyResult, want ApplyStatus) {
	t.Helper()

	if result.Status != want {
		t.Fatalf("status = %q, want %q", result.Status, want)
	}
}

func assertParkedEvent(t *testing.T, pool *pgxpool.Pool, eventID string, expectedVersion int, actualVersion int, reason string) {
	t.Helper()

	var gotExpected int
	var gotActual int
	var gotReason string
	err := pool.QueryRow(context.Background(), `
		SELECT expected_version, actual_version, reason
		FROM parked_events
		WHERE event_id = $1
	`, eventID).Scan(&gotExpected, &gotActual, &gotReason)
	if err != nil {
		t.Fatalf("query parked event: %v", err)
	}
	if gotExpected != expectedVersion {
		t.Fatalf("expected_version = %d, want %d", gotExpected, expectedVersion)
	}
	if gotActual != actualVersion {
		t.Fatalf("actual_version = %d, want %d", gotActual, actualVersion)
	}
	if gotReason != reason {
		t.Fatalf("reason = %q, want %q", gotReason, reason)
	}
}

func assertConflictEvent(t *testing.T, pool *pgxpool.Pool, entityID string, version int, existingEventID string, conflictingEventID string) {
	t.Helper()

	var gotExisting string
	var gotConflicting string
	err := pool.QueryRow(context.Background(), `
		SELECT existing_event_id::text, conflicting_event_id::text
		FROM conflict_events
		WHERE entity_id = $1 AND version = $2
	`, entityID, version).Scan(&gotExisting, &gotConflicting)
	if err != nil {
		t.Fatalf("query conflict event: %v", err)
	}
	if gotExisting != existingEventID {
		t.Fatalf("existing event id = %q, want %q", gotExisting, existingEventID)
	}
	if gotConflicting != conflictingEventID {
		t.Fatalf("conflicting event id = %q, want %q", gotConflicting, conflictingEventID)
	}
}

func assertEntityState(t *testing.T, pool *pgxpool.Pool, entityID string, version int, status string, needsReview bool) {
	t.Helper()

	var gotVersion int
	var gotStatus string
	var gotNeedsReview *bool
	err := pool.QueryRow(context.Background(), `
		SELECT version, state->>'status', (state->>'needs_review')::boolean
		FROM entities
		WHERE entity_id = $1
	`, entityID).Scan(&gotVersion, &gotStatus, &gotNeedsReview)
	if err != nil {
		t.Fatalf("query entity state: %v", err)
	}
	if gotVersion != version {
		t.Fatalf("version = %d, want %d", gotVersion, version)
	}
	if gotStatus != status {
		t.Fatalf("status = %q, want %q", gotStatus, status)
	}
	if gotNeedsReview == nil && needsReview {
		t.Fatal("needs_review is nil, want true")
	}
	if gotNeedsReview != nil && *gotNeedsReview != needsReview {
		t.Fatalf("needs_review = %v, want %v", *gotNeedsReview, needsReview)
	}
}
