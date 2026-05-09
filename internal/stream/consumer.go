package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/udaykr117/chronograph/internal/events"
)

const consumerMaxDeliver = 5

var consumerBackOff = []time.Duration{
	time.Second,
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
}

type Consumer struct {
	js          jetstream.JetStream
	durableName string
	handler     Handler
}

type Handler func(context.Context, events.Event, uint64) error

func NewConsumer(nc *nats.Conn, durableName string, handler Handler) (*Consumer, error) {
	if nc == nil {
		return nil, fmt.Errorf("nats connection is required")
	}
	if durableName == "" {
		return nil, fmt.Errorf("durable name is required")
	}
	if handler == nil {
		return nil, fmt.Errorf("handler is required")
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	return &Consumer{
		js:          js,
		durableName: durableName,
		handler:     handler,
	}, nil
}

func (c *Consumer) EnsureStream(ctx context.Context) error {
	return ensureStream(ctx, c.js)
}

func (c *Consumer) Consume(ctx context.Context) error {
	if err := c.EnsureStream(ctx); err != nil {
		return err
	}
	consumer, err := c.js.CreateOrUpdateConsumer(ctx, StreamName, jetstream.ConsumerConfig{
		Durable:    c.durableName,
		AckPolicy:  jetstream.AckExplicitPolicy,
		MaxDeliver: consumerMaxDeliver,
		BackOff:    consumerBackOff,
	})
	if err != nil {
		return err
	}
	consumeCtx, err := consumer.Consume(func(msg jetstream.Msg) {
		c.handleMessage(ctx, msg)
	})
	if err != nil {
		return err
	}
	<-ctx.Done()
	consumeCtx.Stop()
	if ctx.Err() == context.Canceled {
		return nil
	}
	return ctx.Err()
}

func (c *Consumer) handleMessage(ctx context.Context, msg jetstream.Msg) {
	var event events.Event
	if err := json.Unmarshal(msg.Data(), &event); err != nil {
		_ = msg.Nak()
		return
	}
	if err := events.Validate(event); err != nil {
		_ = msg.Nak()
		return
	}

	metadata, err := msg.Metadata()
	if err != nil {
		_ = msg.Nak()
		return
	}
	jetSeq := metadata.Sequence.Stream
	if err := c.handler(ctx, event, jetSeq); err != nil {
		_ = msg.Nak()
		return
	}
	_ = msg.Ack()
}
