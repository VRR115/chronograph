package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"

	"github.com/udaykr117/chronograph/internal/outbox"
	"github.com/udaykr117/chronograph/internal/rules"
	"github.com/udaykr117/chronograph/internal/sre"
	"github.com/udaykr117/chronograph/internal/storage"
	"github.com/udaykr117/chronograph/internal/stream"
	"github.com/udaykr117/chronograph/internal/worker"
)

const defaultDurableName = "chronograph-worker"

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}

	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = nats.DefaultURL
	}

	durableName := os.Getenv("WORKER_DURABLE")
	if durableName == "" {
		durableName = defaultDurableName
	}

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("connect to postgres: %w", err)
	}
	defer pool.Close()

	nc, err := nats.Connect(natsURL)
	if err != nil {
		return fmt.Errorf("connect to nats: %w", err)
	}
	defer nc.Close()

	engine := rules.NewEngine(sre.SRERules()...)
	store := storage.NewProjectionStore(pool).WithRules(engine)
	processor := worker.NewProcessor(store)

	publisher, err := outbox.New(pool, nc)
	if err != nil {
		return fmt.Errorf("create outbox publisher: %w", err)
	}
	go func() {
		if err := publisher.Run(ctx); err != nil {
			log.Printf("outbox publisher stopped: %v", err)
		}
	}()

	consumer, err := stream.NewConsumer(nc, durableName, processor.Handle)
	if err != nil {
		return fmt.Errorf("create stream consumer: %w", err)
	}

	log.Printf("worker started pid=%d durable=%s nats_url=%s rules=%d",
		os.Getpid(), durableName, natsURL, len(engine.Rules()))

	go func() {
		<-ctx.Done()
		log.Printf("worker pid=%d received shutdown signal, draining...", os.Getpid())
	}()

	if err := consumer.Consume(ctx); err != nil {
		return fmt.Errorf("consume events: %w", err)
	}
	log.Printf("worker pid=%d stopped cleanly", os.Getpid())

	return nil
}
