package stream

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/udaykr117/chronograph/internal/events"
)

type Publisher struct {
	js jetstream.JetStream
}

func NewPublisher(nc *nats.Conn) (*Publisher, error) {
	if nc == nil {
		return nil, fmt.Errorf("nats connection is required")
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("failed to create JetStream context: %w", err)
	}
	return &Publisher{js: js}, nil
}

func (p *Publisher) EnsureStream(ctx context.Context) error {
	return ensureStream(ctx, p.js)
}

func (p *Publisher) Publish(ctx context.Context, event events.Event) error {
	if err := events.Validate(event); err != nil {
		return err
	}
	subject, err := SubjectFor(event)
	if err != nil {
		return err
	}
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = p.js.Publish(
		ctx,
		subject,
		data,
		jetstream.WithMsgID(event.EventID.String()),
	)
	return err
}
