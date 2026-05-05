package worker

import (
	"context"
	"fmt"

	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/storage"
)

type Processor struct {
	store *storage.ProjectionStore
}

func NewProcessor(store *storage.ProjectionStore) *Processor {
	return &Processor{store: store}
}

func (p *Processor) Handle(ctx context.Context, event events.Event, jetSeq uint64) error {
	if p == nil || p.store == nil {
		return fmt.Errorf("processor is not initialized")
	}

	_, err := p.store.ApplyEvent(ctx, event, jetSeq)
	return err
}
