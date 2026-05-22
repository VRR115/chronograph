package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/udaykr117/chronograph/internal/events"
)

type fakeMsg struct {
	data        []byte
	metadata    *jetstream.MsgMetadata
	metadataErr error
	ackCount    int
	nakCount    int
}

func (m *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) {
	if m.metadataErr != nil {
		return nil, m.metadataErr
	}
	return m.metadata, nil
}

func (m *fakeMsg) Data() []byte {
	return m.data
}

func (m *fakeMsg) Headers() nats.Header {
	return nil
}

func (m *fakeMsg) Subject() string {
	return ""
}

func (m *fakeMsg) Reply() string {
	return ""
}

func (m *fakeMsg) Ack() error {
	m.ackCount++
	return nil
}

func (m *fakeMsg) DoubleAck(context.Context) error {
	m.ackCount++
	return nil
}

func (m *fakeMsg) Nak() error {
	m.nakCount++
	return nil
}

func (m *fakeMsg) NakWithDelay(time.Duration) error {
	m.nakCount++
	return nil
}

func (m *fakeMsg) InProgress() error {
	return nil
}

func (m *fakeMsg) Term() error {
	return nil
}

func (m *fakeMsg) TermWithReason(string) error {
	return nil
}

func TestSubjectFor(t *testing.T) {
	event := newTestEvent(t)

	subject, err := SubjectFor(event)
	if err != nil {
		t.Fatalf("SubjectFor returned error: %v", err)
	}

	want := "chronograph.events.Asset.asset-1"
	if subject != want {
		t.Fatalf("subject = %q, want %q", subject, want)
	}
}

func TestSubjectForRejectsReservedSubjectCharacters(t *testing.T) {
	event := newTestEvent(t)
	event.EntityID = "asset.1"

	if _, err := SubjectFor(event); err == nil {
		t.Fatal("SubjectFor returned nil error")
	}
}

func TestEventJSONRoundTrip(t *testing.T) {
	event := newTestEvent(t)

	data, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("Marshal returned error: %v", err)
	}

	var got events.Event
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal returned error: %v", err)
	}
	if err := events.Validate(got); err != nil {
		t.Fatalf("Validate returned error: %v", err)
	}

	if got.EventID != event.EventID {
		t.Fatalf("event id = %s, want %s", got.EventID, event.EventID)
	}
	if got.EventType != event.EventType {
		t.Fatalf("event type = %q, want %q", got.EventType, event.EventType)
	}
	if got.EntityType != event.EntityType {
		t.Fatalf("entity type = %q, want %q", got.EntityType, event.EntityType)
	}
	if got.EntityID != event.EntityID {
		t.Fatalf("entity id = %q, want %q", got.EntityID, event.EntityID)
	}
	if got.Version != event.Version {
		t.Fatalf("version = %d, want %d", got.Version, event.Version)
	}
	if got.CorrelationID != event.CorrelationID {
		t.Fatalf("correlation id = %q, want %q", got.CorrelationID, event.CorrelationID)
	}
	if string(got.Payload) != string(event.Payload) {
		t.Fatalf("payload = %s, want %s", got.Payload, event.Payload)
	}
}

func TestNewPublisherRequiresConnection(t *testing.T) {
	if _, err := NewPublisher(nil); err == nil {
		t.Fatal("NewPublisher returned nil error")
	}
}

func TestNewConsumerRequiresInputs(t *testing.T) {
	handler := func(context.Context, events.Event, uint64) error { return nil }

	if _, err := NewConsumer(nil, "worker", handler); err == nil {
		t.Fatal("NewConsumer returned nil error for nil connection")
	}
	if _, err := NewConsumer(&nats.Conn{}, "", handler); err == nil {
		t.Fatal("NewConsumer returned nil error for empty durable name")
	}
	if _, err := NewConsumer(&nats.Conn{}, "worker", nil); err == nil {
		t.Fatal("NewConsumer returned nil error for nil handler")
	}
}

func TestHandleMessageAcksAfterSuccessfulHandler(t *testing.T) {
	event := newTestEvent(t)
	data := mustMarshalEvent(t, event)

	var handledEvent events.Event
	var handledSeq uint64
	consumer := &Consumer{
		handler: func(_ context.Context, event events.Event, jetSeq uint64) error {
			handledEvent = event
			handledSeq = jetSeq
			return nil
		},
	}
	msg := &fakeMsg{
		data: data,
		metadata: &jetstream.MsgMetadata{
			Sequence: jetstream.SequencePair{Stream: 42},
		},
	}

	consumer.handleMessage(context.Background(), msg)

	if msg.ackCount != 1 {
		t.Fatalf("ack count = %d, want 1", msg.ackCount)
	}
	if msg.nakCount != 0 {
		t.Fatalf("nak count = %d, want 0", msg.nakCount)
	}
	if handledEvent.EventID != event.EventID {
		t.Fatalf("handled event id = %s, want %s", handledEvent.EventID, event.EventID)
	}
	if handledSeq != 42 {
		t.Fatalf("handled seq = %d, want 42", handledSeq)
	}
}

func TestHandleMessageNaksInvalidJSON(t *testing.T) {
	consumer := &Consumer{
		handler: func(context.Context, events.Event, uint64) error {
			t.Fatal("handler should not be called")
			return nil
		},
	}
	msg := &fakeMsg{data: []byte(`{"event_id":`)}

	consumer.handleMessage(context.Background(), msg)

	assertNakOnly(t, msg)
}

func TestHandleMessageNaksInvalidEvent(t *testing.T) {
	event := newTestEvent(t)
	event.EventType = ""

	consumer := &Consumer{
		handler: func(context.Context, events.Event, uint64) error {
			t.Fatal("handler should not be called")
			return nil
		},
	}
	msg := &fakeMsg{data: mustMarshalEvent(t, event)}

	consumer.handleMessage(context.Background(), msg)

	assertNakOnly(t, msg)
}

func TestHandleMessageNaksMetadataError(t *testing.T) {
	consumer := &Consumer{
		handler: func(context.Context, events.Event, uint64) error {
			t.Fatal("handler should not be called")
			return nil
		},
	}
	msg := &fakeMsg{
		data:        mustMarshalEvent(t, newTestEvent(t)),
		metadataErr: errors.New("metadata unavailable"),
	}

	consumer.handleMessage(context.Background(), msg)

	assertNakOnly(t, msg)
}

func TestHandleMessageNaksHandlerError(t *testing.T) {
	consumer := &Consumer{
		handler: func(context.Context, events.Event, uint64) error {
			return errors.New("handler failed")
		},
	}
	msg := &fakeMsg{
		data: mustMarshalEvent(t, newTestEvent(t)),
		metadata: &jetstream.MsgMetadata{
			Sequence: jetstream.SequencePair{Stream: 42},
		},
	}

	consumer.handleMessage(context.Background(), msg)

	assertNakOnly(t, msg)
}

func newTestEvent(t *testing.T) events.Event {
	t.Helper()

	event, err := events.NewRootEvent(
		"EntityCreated",
		"Asset",
		"asset-1",
		1,
		"run-1",
		map[string]any{"name": "Pump A"},
	)
	if err != nil {
		t.Fatalf("NewRootEvent returned error: %v", err)
	}
	return event
}

func mustMarshalEvent(t *testing.T, event events.Event) []byte {
	t.Helper()

	data, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("Marshal returned error: %v", err)
	}
	return data
}

func assertNakOnly(t *testing.T, msg *fakeMsg) {
	t.Helper()

	if msg.ackCount != 0 {
		t.Fatalf("ack count = %d, want 0", msg.ackCount)
	}
	if msg.nakCount != 1 {
		t.Fatalf("nak count = %d, want 1", msg.nakCount)
	}
}

func TestIntegrationPublishConsume(t *testing.T) {
	natsURL := os.Getenv("CHRONOGRAPH_NATS_URL")
	if natsURL == "" {
		t.Skip("set CHRONOGRAPH_NATS_URL to run integration test")
	}

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	// Unique entity_id per run + subject-filtered consumer means we don't need
	// to touch the production stream. Live demo data stays put when tests run.
	entityID := fmt.Sprintf("asset-integration-%d", time.Now().UnixNano())
	testSubject := SubjectRoot + ".Asset." + entityID
	durableName := fmt.Sprintf("test-worker-%d", time.Now().UnixNano())

	t.Cleanup(func() {
		ctx := context.Background()
		_ = js.DeleteConsumer(ctx, StreamName, durableName)
		if s, err := js.Stream(ctx, StreamName); err == nil {
			_ = s.Purge(ctx, jetstream.WithPurgeSubject(testSubject))
		}
	})

	publisher, err := NewPublisher(nc)
	if err != nil {
		t.Fatal(err)
	}

	if err := publisher.EnsureStream(context.Background()); err != nil {
		t.Fatal(err)
	}

	received := make(chan events.Event, 1)
	receivedSeq := make(chan uint64, 1)

	consumer, err := NewConsumer(nc, durableName, func(ctx context.Context, event events.Event, jetSeq uint64) error {
		received <- event
		receivedSeq <- jetSeq
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	consumer.WithFilterSubject(testSubject)

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		_ = consumer.Consume(runCtx)
	}()

	event, err := events.NewRootEvent(
		"EntityCreated",
		"Asset",
		entityID,
		1,
		"integration-run-1",
		map[string]any{"name": "Pump A"},
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := publisher.Publish(context.Background(), event); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-received:
		if got.EventID != event.EventID {
			t.Fatalf("event id = %s, want %s", got.EventID, event.EventID)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for event")
	}

	select {
	case seq := <-receivedSeq:
		if seq == 0 {
			t.Fatal("expected non-zero JetStream sequence")
		}

	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for JetStream sequence")
	}
}

// TestIntegrationConsumerWithoutFilter exercises the production worker's code
// path: a Consumer with no FilterSubject. We publish two events on different
// subjects with a unique entity prefix and assert both arrive. Tests the
// "see everything" path that the filtered test above does not.
func TestIntegrationConsumerWithoutFilter(t *testing.T) {
	natsURL := os.Getenv("CHRONOGRAPH_NATS_URL")
	if natsURL == "" {
		t.Skip("set CHRONOGRAPH_NATS_URL to run integration test")
	}

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	suffix := time.Now().UnixNano()
	entityA := fmt.Sprintf("unfiltered-a-%d", suffix)
	entityB := fmt.Sprintf("unfiltered-b-%d", suffix)
	durableName := fmt.Sprintf("test-unfiltered-%d", suffix)

	t.Cleanup(func() {
		ctx := context.Background()
		_ = js.DeleteConsumer(ctx, StreamName, durableName)
		if s, err := js.Stream(ctx, StreamName); err == nil {
			_ = s.Purge(ctx, jetstream.WithPurgeSubject(SubjectRoot+".Asset."+entityA))
			_ = s.Purge(ctx, jetstream.WithPurgeSubject(SubjectRoot+".Asset."+entityB))
		}
	})

	publisher, err := NewPublisher(nc)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.EnsureStream(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The consumer needs DeliverNew so it doesn't pick up pre-existing
	// events on the shared stream from other tests / seed data.
	seen := make(chan string, 16)
	consumer, err := NewConsumer(nc, durableName, func(ctx context.Context, event events.Event, _ uint64) error {
		// Filter in the handler instead of via FilterSubject so we still
		// exercise the unfiltered consumer path.
		if event.EntityID == entityA || event.EntityID == entityB {
			seen <- event.EntityID
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	consumer.WithDeliverNew()

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = consumer.Consume(runCtx) }()

	// Give the consumer a moment to register with JetStream so DeliverNew
	// catches the publishes below.
	time.Sleep(500 * time.Millisecond)

	for _, ent := range []string{entityA, entityB} {
		ev, err := events.NewRootEvent("EntityCreated", "Asset", ent, 1, "unfiltered-run", map[string]any{"name": ent})
		if err != nil {
			t.Fatal(err)
		}
		if err := publisher.Publish(context.Background(), ev); err != nil {
			t.Fatal(err)
		}
	}

	got := map[string]bool{}
	deadline := time.After(8 * time.Second)
	for len(got) < 2 {
		select {
		case id := <-seen:
			got[id] = true
		case <-deadline:
			t.Fatalf("only received %d/2 events: %v", len(got), got)
		}
	}
	if !got[entityA] || !got[entityB] {
		t.Fatalf("missed one entity: %v", got)
	}
}
