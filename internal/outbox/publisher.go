package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"

	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/stream"
)

// Publisher drains the transactional outbox into JetStream. Derived events
// land in the outbox inside the same projection tx that wrote them, so
// publishing is at-least-once: M4's processed_events PK absorbs dupes if a
// crash between publish-and-mark causes a re-attempt.
type Publisher struct {
	pool      *pgxpool.Pool
	publisher *stream.Publisher
	interval  time.Duration
	batchSize int
}

func New(pool *pgxpool.Pool, nc *nats.Conn) (*Publisher, error) {
	sp, err := stream.NewPublisher(nc)
	if err != nil {
		return nil, fmt.Errorf("create stream publisher: %w", err)
	}
	return &Publisher{
		pool:      pool,
		publisher: sp,
		interval:  200 * time.Millisecond,
		batchSize: 50,
	}, nil
}

// WithInterval overrides the default poll cadence (200ms). Useful in tests.
func (p *Publisher) WithInterval(d time.Duration) *Publisher {
	p.interval = d
	return p
}

// Run polls the outbox until ctx is cancelled. Each tick drains in batches
// until no rows remain, then waits for the next interval.
func (p *Publisher) Run(ctx context.Context) error {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			for {
				n, err := p.DrainBatch(ctx)
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return nil
					}
					log.Printf("outbox: drain error: %v", err)
					break
				}
				if n == 0 {
					break
				}
			}
		}
	}
}

// DrainBatch publishes one batch of pending outbox rows. Returns the number of
// rows successfully published.
func (p *Publisher) DrainBatch(ctx context.Context) (int, error) {
	type pending struct {
		outboxID uuid.UUID
		raw      []byte
	}

	rows, err := p.pool.Query(ctx, `
		SELECT outbox_id, event
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY created_at ASC
		LIMIT $1
	`, p.batchSize)
	if err != nil {
		return 0, fmt.Errorf("query outbox: %w", err)
	}
	var batch []pending
	for rows.Next() {
		var item pending
		if err := rows.Scan(&item.outboxID, &item.raw); err != nil {
			rows.Close()
			return 0, err
		}
		batch = append(batch, item)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	var published int
	for _, item := range batch {
		var ev events.Event
		if err := json.Unmarshal(item.raw, &ev); err != nil {
			p.markPublishError(ctx, item.outboxID, err)
			continue
		}
		if err := p.publisher.Publish(ctx, ev); err != nil {
			p.markPublishError(ctx, item.outboxID, err)
			continue
		}
		if _, err := p.pool.Exec(ctx, `
			UPDATE outbox
			SET published_at = now(), publish_error = NULL
			WHERE outbox_id = $1
		`, item.outboxID); err != nil {
			return published, fmt.Errorf("mark published: %w", err)
		}
		published++
	}
	return published, nil
}

func (p *Publisher) markPublishError(ctx context.Context, id uuid.UUID, err error) {
	_, _ = p.pool.Exec(ctx, `UPDATE outbox SET publish_error = $2 WHERE outbox_id = $1`, id, err.Error())
}
