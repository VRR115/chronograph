package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/rules"
	"github.com/udaykr117/chronograph/internal/storage"
	"github.com/udaykr117/chronograph/internal/stream"
	"github.com/udaykr117/chronograph/internal/worker"
)

type Options struct {
	// From is the first JetStream sequence to process (inclusive). Zero means
	// start at the stream's FirstSeq.
	From uint64
	// Until is the last JetStream sequence to process (inclusive). Zero means
	// drain to the stream's current LastSeq. Tests use this to bound replay
	// to the events they themselves published instead of nuking the stream.
	Until uint64
	// SubjectFilter overrides the default subject pattern. Empty means
	// use stream.SubjectPattern (chronograph.events.>).
	SubjectFilter string
}

type Report struct {
	FromSequence uint64
	LastSequence uint64
	Processed    int
	Duration     time.Duration
	StateHash    string
	Counts       storage.Counts
}

func (r Report) String() string {
	return fmt.Sprintf(
		"replay complete\n"+
			"  range:      %d -> %d\n"+
			"  processed:  %d events in %s\n"+
			"  events:     %d\n"+
			"  entities:   %d\n"+
			"  edges:      %d\n"+
			"  lineage:    %d\n"+
			"  parked:     %d\n"+
			"  conflicts:  %d\n"+
			"  state_hash: %s\n",
		r.FromSequence, r.LastSequence,
		r.Processed, r.Duration.Truncate(time.Millisecond),
		r.Counts.Events,
		r.Counts.Entities,
		r.Counts.Edges,
		r.Counts.EventLineage,
		r.Counts.ParkedEvents,
		r.Counts.ConflictEvents,
		r.StateHash,
	)
}

func Run(ctx context.Context, store *storage.ProjectionStore, js jetstream.JetStream, opts Options) (Report, error) {
	if store == nil {
		return Report{}, fmt.Errorf("nil projection store")
	}
	if js == nil {
		return Report{}, fmt.Errorf("nil jetstream context")
	}

	// Replay mode tells the rules engine to write lineage + edges but skip
	// outbox writes — derived events are already in the stream from the
	// original run and will be re-applied as we drain.
	ctx = rules.WithReplayMode(ctx)

	start := time.Now()

	if err := store.ResetProjections(ctx); err != nil {
		return Report{}, fmt.Errorf("reset projections: %w", err)
	}

	s, err := js.Stream(ctx, stream.StreamName)
	if err != nil {
		return Report{}, fmt.Errorf("locate stream %q: %w", stream.StreamName, err)
	}
	info, err := s.Info(ctx)
	if err != nil {
		return Report{}, fmt.Errorf("stream info: %w", err)
	}

	from := opts.From
	if from == 0 || from < info.State.FirstSeq {
		from = info.State.FirstSeq
	}
	last := info.State.LastSeq
	if opts.Until > 0 && opts.Until < last {
		last = opts.Until
	}

	if info.State.Msgs == 0 || last < from {
		return finalize(ctx, store, start, from, last, 0)
	}

	filter := opts.SubjectFilter
	if filter == "" {
		filter = stream.SubjectPattern
	}

	cons, err := js.OrderedConsumer(ctx, stream.StreamName, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{filter},
		DeliverPolicy:  jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:    from,
		ReplayPolicy:   jetstream.ReplayInstantPolicy,
	})
	if err != nil {
		return Report{}, fmt.Errorf("create ordered consumer: %w", err)
	}

	iter, err := cons.Messages()
	if err != nil {
		return Report{}, fmt.Errorf("start consume: %w", err)
	}
	defer iter.Stop()

	processor := worker.NewProcessor(store)
	var processed int

	for {
		if err := ctx.Err(); err != nil {
			return Report{}, err
		}
		msg, err := iter.Next()
		if err != nil {
			return Report{}, fmt.Errorf("read message: %w", err)
		}

		meta, err := msg.Metadata()
		if err != nil {
			return Report{}, fmt.Errorf("metadata: %w", err)
		}

		var event events.Event
		if err := json.Unmarshal(msg.Data(), &event); err != nil {
			return Report{}, fmt.Errorf("decode event seq=%d: %w", meta.Sequence.Stream, err)
		}

		if err := processor.Handle(ctx, event, meta.Sequence.Stream); err != nil {
			return Report{}, fmt.Errorf("apply seq=%d: %w", meta.Sequence.Stream, err)
		}
		processed++

		// Stop when this was the last pending message, or when we've reached
		// the configured Until cap. NumPending is robust to deleted seqs in
		// the range, where checking against LastSeq would hang.
		if meta.NumPending == 0 || meta.Sequence.Stream >= last {
			break
		}
	}

	return finalize(ctx, store, start, from, last, processed)
}

func finalize(ctx context.Context, store *storage.ProjectionStore, start time.Time, from, last uint64, processed int) (Report, error) {
	hash, err := store.StateHash(ctx)
	if err != nil {
		return Report{}, fmt.Errorf("state hash: %w", err)
	}
	counts, err := store.Counts(ctx)
	if err != nil {
		return Report{}, fmt.Errorf("counts: %w", err)
	}
	return Report{
		FromSequence: from,
		LastSequence: last,
		Processed:    processed,
		Duration:     time.Since(start),
		StateHash:    hash,
		Counts:       counts,
	}, nil
}
