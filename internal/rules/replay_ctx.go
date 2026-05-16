package rules

import "context"

type ctxKey int

const replayModeKey ctxKey = 0

// WithReplayMode marks the context as a replay run so the engine writes lineage
// and edges but skips the outbox — derived events are already in the JetStream
// stream from the original run and will be re-applied by the replay loop.
func WithReplayMode(ctx context.Context) context.Context {
	return context.WithValue(ctx, replayModeKey, true)
}

// IsReplaying reports whether the context was marked by WithReplayMode.
func IsReplaying(ctx context.Context) bool {
	v, _ := ctx.Value(replayModeKey).(bool)
	return v
}
