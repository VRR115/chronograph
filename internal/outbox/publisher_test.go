package outbox

import (
	"context"
	"testing"
	"time"
)

func TestErrorBackoffLadder(t *testing.T) {
	tests := []struct {
		name        string
		consecutive int
		want        time.Duration
	}{
		{"zero is no wait", 0, 0},
		{"first failure 500ms", 1, 500 * time.Millisecond},
		{"second 1s", 2, time.Second},
		{"third 2s", 3, 2 * time.Second},
		{"fourth 5s", 4, 5 * time.Second},
		{"fifth 15s", 5, 15 * time.Second},
		{"sixth 30s", 6, 30 * time.Second},
		{"clamps past ladder", 100, 30 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := errorBackoff(tt.consecutive)
			if got != tt.want {
				t.Fatalf("errorBackoff(%d) = %s, want %s", tt.consecutive, got, tt.want)
			}
		})
	}
}

func TestSleepCtxReturnsFalseOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sleepCtx(ctx, 5*time.Second) {
		t.Fatal("sleepCtx returned true after context cancel; expected false")
	}
}

func TestSleepCtxReturnsTrueAfterWait(t *testing.T) {
	start := time.Now()
	if !sleepCtx(context.Background(), 20*time.Millisecond) {
		t.Fatal("sleepCtx returned false for normal wait")
	}
	if elapsed := time.Since(start); elapsed < 15*time.Millisecond {
		t.Fatalf("sleepCtx returned too fast: %s", elapsed)
	}
}

func TestSleepCtxZeroIsImmediate(t *testing.T) {
	start := time.Now()
	if !sleepCtx(context.Background(), 0) {
		t.Fatal("sleepCtx(0) returned false")
	}
	if time.Since(start) > 5*time.Millisecond {
		t.Fatal("sleepCtx(0) wasn't immediate")
	}
}
