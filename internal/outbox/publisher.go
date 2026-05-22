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

// maxAttempts caps how many times a single outbox row is retried before it
// stops being picked up. After this, publish_error stays stamped and the row
// stays unpublished — visible to operators but not consuming retry budget.
const maxAttempts = 6

// backoff is the wait between attempts. The Nth attempt (1-indexed) waits
// backoff[N-1] before the next try, falling back to the last entry past the
// table length. Matches the JetStream consumer ladder in spirit.
var backoff = []time.Duration{
	200 * time.Millisecond,
	1 * time.Second,
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
	10 * time.Minute,
}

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

// drainErrorBackoff caps wait between repeated drain failures at 30s. Resets
// on first success. Keeps the log readable when Postgres is down — without
// this, the 200ms ticker spams ~5 errors/sec into the log forever.
var drainErrorBackoff = []time.Duration{
	500 * time.Millisecond,
	1 * time.Second,
	2 * time.Second,
	5 * time.Second,
	15 * time.Second,
	30 * time.Second,
}

// Run polls the outbox until ctx is cancelled. Each tick drains in batches
// until no eligible rows remain, then waits for the next interval. Consecutive
// errors trigger an exponential backoff so a downed Postgres doesn't fill the
// log with reconnect noise.
func (p *Publisher) Run(ctx context.Context) error {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	consecutiveErrs := 0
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
					consecutiveErrs++
					wait := errorBackoff(consecutiveErrs)
					log.Printf("outbox: drain error (attempt=%d, sleeping %s): %v", consecutiveErrs, wait, err)
					if !sleepCtx(ctx, wait) {
						return nil
					}
					break
				}
				consecutiveErrs = 0
				if n == 0 {
					break
				}
			}
		}
	}
}

// errorBackoff returns the wait duration for the Nth consecutive failure.
// Clamps to the last entry past the table length.
func errorBackoff(consecutive int) time.Duration {
	if consecutive < 1 {
		return 0
	}
	idx := consecutive - 1
	if idx >= len(drainErrorBackoff) {
		idx = len(drainErrorBackoff) - 1
	}
	return drainErrorBackoff[idx]
}

// sleepCtx waits d, returning false if ctx is cancelled before that.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// DrainBatch publishes one batch of pending outbox rows whose next_attempt_at
// is now or in the past. Failures mark publish_error + bump attempt_count +
// stamp next_attempt_at using the backoff ladder; rows that hit maxAttempts
// stay in place but are excluded from future drains.
func (p *Publisher) DrainBatch(ctx context.Context) (int, error) {
	type pending struct {
		outboxID uuid.UUID
		raw      []byte
		attempt  int
	}

	rows, err := p.pool.Query(ctx, `
		SELECT outbox_id, event, attempt_count
		FROM outbox
		WHERE published_at IS NULL
		  AND attempt_count < $2
		  AND (next_attempt_at IS NULL OR next_attempt_at <= now())
		ORDER BY created_at ASC
		LIMIT $1
	`, p.batchSize, maxAttempts)
	if err != nil {
		return 0, fmt.Errorf("query outbox: %w", err)
	}
	var batch []pending
	for rows.Next() {
		var item pending
		if err := rows.Scan(&item.outboxID, &item.raw, &item.attempt); err != nil {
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
			p.markFailure(ctx, item.outboxID, item.attempt+1, err)
			continue
		}
		if err := p.publisher.Publish(ctx, ev); err != nil {
			p.markFailure(ctx, item.outboxID, item.attempt+1, err)
			continue
		}
		if _, err := p.pool.Exec(ctx, `
			UPDATE outbox
			SET published_at   = now(),
			    publish_error  = NULL,
			    attempt_count  = attempt_count + 1,
			    next_attempt_at = NULL
			WHERE outbox_id = $1
		`, item.outboxID); err != nil {
			return published, fmt.Errorf("mark published: %w", err)
		}
		published++
	}
	return published, nil
}

func (p *Publisher) markFailure(ctx context.Context, id uuid.UUID, attempt int, err error) {
	// Use Postgres's now() so we don't mix Go wall-clock with Postgres clock —
	// both the WHERE filter in DrainBatch and this UPDATE evaluate against the
	// same source. The eligibility check (next_attempt_at <= now()) is then
	// immune to local clock skew.
	backoffSecs := backoffFor(attempt).Seconds()
	_, _ = p.pool.Exec(ctx, `
		UPDATE outbox
		SET publish_error   = $2,
		    attempt_count   = $3,
		    next_attempt_at = now() + make_interval(secs => $4)
		WHERE outbox_id = $1
	`, id, err.Error(), attempt, backoffSecs)
}

func backoffFor(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	idx := attempt - 1
	if idx >= len(backoff) {
		idx = len(backoff) - 1
	}
	return backoff[idx]
}
