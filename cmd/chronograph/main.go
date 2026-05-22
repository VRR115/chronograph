package main

import (
	"context"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	chronograph "github.com/udaykr117/chronograph"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/udaykr117/chronograph/internal/api"
	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/replay"
	"github.com/udaykr117/chronograph/internal/rules"
	"github.com/udaykr117/chronograph/internal/sre"
	"github.com/udaykr117/chronograph/internal/storage"
	"github.com/udaykr117/chronograph/internal/stream"
)

func init() {
	storage.SetEmbeddedMigrations(chronograph.Migrations)
	// Mount the embedded UI directory on the API server. Stripping the leading
	// "web" prefix so /app.js maps to web/app.js inside the embed.
	if sub, err := fs.Sub(chronograph.WebUI, "web"); err == nil {
		api.SetWebUI(sub)
	}
}

func main() {
	if len(os.Args) < 2 {
		usage(os.Stderr)
		os.Exit(2)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch cmd {
	case "migrate":
		err = runMigrate(ctx, args)
	case "replay":
		err = runReplay(ctx, args)
	case "seed":
		err = runSeed(ctx, args)
	case "api":
		err = runAPI(ctx, args)
	case "help", "-h", "--help":
		usage(os.Stdout)
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n\n", cmd)
		usage(os.Stderr)
		os.Exit(2)
	}

	if err != nil {
		log.Fatal(err)
	}
}

func usage(w *os.File) {
	fmt.Fprintln(w, "usage: chronograph <command> [options]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "commands:")
	fmt.Fprintln(w, "  migrate              apply database migrations from MIGRATIONS_DIR")
	fmt.Fprintln(w, "  seed                 publish SRE incident demo events to JetStream")
	fmt.Fprintln(w, "  replay [--from N]    reset projections and re-derive from JetStream")
	fmt.Fprintln(w, "  api [--addr :8080]   start the read-side HTTP query API")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "environment:")
	fmt.Fprintln(w, "  DATABASE_URL         postgres connection string (required for migrate/replay)")
	fmt.Fprintln(w, "  NATS_URL             nats connection string (default nats://127.0.0.1:4222)")
	fmt.Fprintln(w, "  MIGRATIONS_DIR       directory of *.up.sql files (default ./migrations)")
}

func runMigrate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	dirFlag := fs.String("dir", "", "migrations directory (overrides embedded migrations and MIGRATIONS_DIR)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	// Resolution: --dir > MIGRATIONS_DIR > embedded.
	dir := *dirFlag
	if dir == "" {
		dir = os.Getenv("MIGRATIONS_DIR")
	}

	pool, err := openPool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()

	applied, err := storage.ApplyMigrations(ctx, pool, dir)
	if err != nil {
		return err
	}
	if len(applied) == 0 {
		fmt.Println("no pending migrations")
		return nil
	}
	fmt.Printf("applied %d migration(s):\n", len(applied))
	for _, name := range applied {
		fmt.Printf("  - %s\n", name)
	}
	return nil
}

func runReplay(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	from := fs.Uint64("from", 0, "JetStream sequence to start from (0 = stream start)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	pool, err := openPool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()

	nc, err := openNATS()
	if err != nil {
		return err
	}
	defer func() { _ = nc.Drain() }()

	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("init jetstream: %w", err)
	}

	store := storage.NewProjectionStore(pool).WithRules(rules.NewEngine(sre.SRERules()...))
	report, err := replay.Run(ctx, store, js, replay.Options{From: *from})
	if err != nil {
		return err
	}
	fmt.Print(report)
	return nil
}

// openPool builds a pgxpool with explicit sizing. Default (max(4, NumCPU)) is
// fine for dev but undersized for a production projection store that fans out
// HTTP reads + worker projections + outbox drains. MaxConnIdleTime keeps the
// pool from holding sockets open against PgBouncer / RDS proxy idle timeouts.
func openPool(ctx context.Context) (*pgxpool.Pool, error) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	cfg.MaxConns = int32(envIntOr("DB_MAX_CONNS", 25))
	cfg.MinConns = int32(envIntOr("DB_MIN_CONNS", 2))
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.MaxConnLifetime = 1 * time.Hour
	cfg.HealthCheckPeriod = 30 * time.Second

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect to postgres: %w", err)
	}
	return pool, nil
}

// envIntOr reads an int env var with a fallback, falling back silently on
// parse errors so a typo can't crash startup.
func envIntOr(key string, fallback int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func openNATS() (*nats.Conn, error) {
	url := envOr("NATS_URL", nats.DefaultURL)
	nc, err := nats.Connect(url)
	if err != nil {
		return nil, fmt.Errorf("connect to nats: %w", err)
	}
	return nc, nil
}

func runSeed(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	reset := fs.Bool("reset", false, "purge stream and reset projections before seeding (stop the worker first to avoid in-flight events landing post-truncate)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	nc, err := openNATS()
	if err != nil {
		return err
	}
	defer func() { _ = nc.Drain() }()

	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("init jetstream: %w", err)
	}

	if *reset {
		pool, err := openPool(ctx)
		if err != nil {
			return err
		}
		defer pool.Close()

		store := storage.NewProjectionStore(pool)
		if err := store.ResetProjections(ctx); err != nil {
			return fmt.Errorf("reset projections: %w", err)
		}
		if s, err := js.Stream(ctx, stream.StreamName); err == nil {
			if err := s.Purge(ctx); err != nil {
				return fmt.Errorf("purge stream: %w", err)
			}
		}
		fmt.Println("reset: projections cleared, stream purged")
	}

	pub, err := stream.NewPublisher(nc)
	if err != nil {
		return fmt.Errorf("create publisher: %w", err)
	}
	if err := pub.EnsureStream(ctx); err != nil {
		return fmt.Errorf("ensure stream: %w", err)
	}

	type step struct {
		eventType  string
		entityType string
		entityID   string
		version    int
		payload    map[string]any
	}

	steps := []step{
		// Static topology — full initial state per entity
		{"ServiceRegistered", "service", "postgres-main", 1, map[string]any{
			"role": "primary-database", "status": "healthy",
		}},
		{"ServiceRegistered", "service", "payment-api", 1, map[string]any{
			"role": "payment-processor", "status": "healthy", "depends_on": "postgres-main",
		}},
		{"ServiceRegistered", "service", "auth-api", 1, map[string]any{
			"role": "authentication", "status": "healthy", "depends_on": "postgres-main",
		}},
		{"ServiceRegistered", "service", "gateway", 1, map[string]any{
			"role": "api-gateway", "status": "healthy", "monitors": []string{"payment-api", "auth-api"},
		}},
		{"ServiceRegistered", "service", "queue-worker", 1, map[string]any{
			"role": "async-processor", "status": "healthy", "depends_on": "payment-api",
		}},
		{"ServiceRegistered", "service", "alert-svc", 1, map[string]any{
			"role": "alerting", "status": "healthy",
		}},
		{"ServiceRegistered", "service", "health-dashboard", 1, map[string]any{
			"role": "observability", "status": "healthy",
		}},

		// Incident: DB latency spike
		{"MetricThresholdBreached", "service", "postgres-main", 2, map[string]any{
			"status": "degraded", "metric": "p99_query_latency_ms", "value": 4200, "threshold": 500,
		}},

		// Payment API times out — only the delta fields
		{"HealthCheckFailed", "service", "payment-api", 2, map[string]any{
			"status": "degraded", "check": "db_connection", "error": "context deadline exceeded",
		}},
		{"HealthCheckFailed", "service", "payment-api", 3, map[string]any{
			"status": "degraded", "check": "db_connection", "consecutive_failures": 3,
		}},

		// Auth API also degraded
		{"HealthCheckFailed", "service", "auth-api", 2, map[string]any{
			"status": "degraded", "check": "db_connection", "error": "context deadline exceeded",
		}},

		// Retry storm
		{"RetryStormDetected", "service", "payment-api", 4, map[string]any{
			"status": "critical", "retries_per_second": 847, "normal_rps": 12,
		}},

		// Queue backs up
		{"QueueDepthExceeded", "service", "queue-worker", 2, map[string]any{
			"status": "critical", "depth": 14200, "max_depth": 1000,
		}},

		// Gateway returns 503s
		{"UpstreamDegraded", "service", "gateway", 2, map[string]any{
			"status": "critical", "upstream": "payment-api", "error_rate_pct": 94,
		}},

		// Alert fires
		{"AlertFired", "service", "alert-svc", 2, map[string]any{
			"status": "firing", "severity": "P1",
			"title":    "Payment API critical — DB latency cascade",
			"entities": []string{"postgres-main", "payment-api", "queue-worker", "gateway"},
		}},

		// DB recovers
		{"MetricRecovered", "service", "postgres-main", 3, map[string]any{
			"status": "healthy", "metric": "p99_query_latency_ms", "value": 48,
		}},

		// Services recover in order
		{"HealthCheckPassed", "service", "payment-api", 5, map[string]any{
			"status": "healthy", "check": "db_connection",
		}},
		{"HealthCheckPassed", "service", "auth-api", 3, map[string]any{
			"status": "healthy", "check": "db_connection",
		}},
		{"QueueDrained", "service", "queue-worker", 3, map[string]any{
			"status": "healthy", "depth": 0,
		}},
		{"UpstreamRecovered", "service", "gateway", 3, map[string]any{
			"status": "healthy", "upstream": "payment-api", "error_rate_pct": 0.2,
		}},
		{"AlertResolved", "service", "alert-svc", 3, map[string]any{
			"status": "resolved", "severity": "P1",
			"title":            "Payment API critical — resolved",
			"duration_minutes": 14,
		}},
	}

	correlationID := "incident-2026-db-latency-cascade"
	fmt.Printf("seeding %d events  correlation=%s\n\n", len(steps), correlationID)

	// 50ms between publishes spreads OccurredAt across ~1 second so the M12
	// scrubber has visible animation windows. Without spacing, every edge
	// opens and closes in the same millisecond.
	const interStepDelay = 50 * time.Millisecond

	for i, s := range steps {
		ev, err := events.NewRootEvent(s.eventType, s.entityType, s.entityID, s.version, correlationID, s.payload)
		if err != nil {
			return fmt.Errorf("build %s/%s v%d: %w", s.entityType, s.entityID, s.version, err)
		}
		if err := pub.Publish(ctx, ev); err != nil {
			return fmt.Errorf("publish %s/%s v%d: %w", s.entityType, s.entityID, s.version, err)
		}
		fmt.Printf("  %-30s  %-16s  v%d\n", s.eventType, s.entityID, s.version)
		if i < len(steps)-1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(interStepDelay):
			}
		}
	}

	fmt.Printf("\ndone — %d events published\n", len(steps))
	return nil
}

func runAPI(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("api", flag.ExitOnError)
	addr := fs.String("addr", ":8080", "listen address")
	if err := fs.Parse(args); err != nil {
		return err
	}

	pool, err := openPool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()

	server := api.NewServer(pool)
	log.Printf("api listening on %s", *addr)
	return server.ListenAndServe(ctx, *addr)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
