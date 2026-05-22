package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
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
	js            jetstream.JetStream
	durableName   string
	filterSubject string
	deliverPolicy jetstream.DeliverPolicy
	handler       Handler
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
		js:            js,
		durableName:   durableName,
		deliverPolicy: jetstream.DeliverAllPolicy,
		handler:       handler,
	}, nil
}

// WithFilterSubject restricts the consumer to a single subject (e.g.
// "chronograph.events.service.payment-api"). Default is no filter — sees
// every event on the stream.
func (c *Consumer) WithFilterSubject(subject string) *Consumer {
	c.filterSubject = subject
	return c
}

// WithDeliverNew starts the consumer at the next message published, ignoring
// anything already in the stream. Used by integration tests that want
// hermetic delivery without purging shared streams.
func (c *Consumer) WithDeliverNew() *Consumer {
	c.deliverPolicy = jetstream.DeliverNewPolicy
	return c
}

func (c *Consumer) EnsureStream(ctx context.Context) error {
	return ensureStream(ctx, c.js)
}

func (c *Consumer) Consume(ctx context.Context) error {
	if err := c.EnsureStream(ctx); err != nil {
		return err
	}
	cfg := jetstream.ConsumerConfig{
		Durable:       c.durableName,
		AckPolicy:     jetstream.AckExplicitPolicy,
		MaxDeliver:    consumerMaxDeliver,
		BackOff:       consumerBackOff,
		DeliverPolicy: c.deliverPolicy,
	}
	if c.filterSubject != "" {
		cfg.FilterSubject = c.filterSubject
	}
	consumer, err := c.js.CreateOrUpdateConsumer(ctx, StreamName, cfg)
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
		log.Printf("consumer: nak (decode failed): %v", err)
		_ = msg.Nak()
		return
	}
	if err := events.Validate(event); err != nil {
		log.Printf("consumer: nak (validate failed) event_id=%s: %v", event.EventID, err)
		_ = msg.Nak()
		return
	}

	metadata, err := msg.Metadata()
	if err != nil {
		log.Printf("consumer: nak (metadata unavailable) event_id=%s: %v", event.EventID, err)
		_ = msg.Nak()
		return
	}
	jetSeq := metadata.Sequence.Stream
	if err := c.handler(ctx, event, jetSeq); err != nil {
		log.Printf("consumer: nak (handler failed) event_id=%s jet_seq=%d: %v", event.EventID, jetSeq, err)
		_ = msg.Nak()
		return
	}
	_ = msg.Ack()
}
