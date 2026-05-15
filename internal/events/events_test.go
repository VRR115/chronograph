package events

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

type testPayload struct {
	Value string `json:"value"`
}

func TestNewRootEventCreatesValidGenericEvent(t *testing.T) {
	event, err := NewRootEvent("ThingCreated", "Thing", "thing-1", 1, "run-1", testPayload{Value: "created"})
	if err != nil {
		t.Fatalf("NewRootEvent returned error: %v", err)
	}

	if event.EventID == uuid.Nil {
		t.Fatal("expected event id")
	}
	if event.EventType != "ThingCreated" {
		t.Fatalf("event type = %q, want %q", event.EventType, "ThingCreated")
	}
	if event.EntityType != "Thing" {
		t.Fatalf("entity type = %q, want %q", event.EntityType, "Thing")
	}
	if event.EntityID != "thing-1" {
		t.Fatalf("entity id = %q, want %q", event.EntityID, "thing-1")
	}
	if event.Version != 1 {
		t.Fatalf("version = %d, want %d", event.Version, 1)
	}
	if event.CorrelationID != "run-1" {
		t.Fatalf("correlation id = %q, want %q", event.CorrelationID, "run-1")
	}
	if event.CausationID != nil {
		t.Fatal("expected root event causation id to be nil")
	}
	if event.OccurredAt.IsZero() {
		t.Fatal("expected occurred_at")
	}
	if err := Validate(event); err != nil {
		t.Fatalf("Validate returned error: %v", err)
	}
}

func TestNewDerivedEventInheritsCorrelationIDAndSetsCausationID(t *testing.T) {
	cause, err := NewRootEvent("ThingCreated", "Thing", "thing-1", 1, "run-1", testPayload{Value: "created"})
	if err != nil {
		t.Fatalf("NewRootEvent returned error: %v", err)
	}

	effect, err := NewDerivedEvent(cause, "ThingUpdated", "Thing", "thing-1", 2, testPayload{Value: "updated"})
	if err != nil {
		t.Fatalf("NewDerivedEvent returned error: %v", err)
	}

	if effect.CorrelationID != cause.CorrelationID {
		t.Fatalf("correlation id = %q, want %q", effect.CorrelationID, cause.CorrelationID)
	}
	if effect.CausationID == nil {
		t.Fatal("expected causation id")
	}
	if *effect.CausationID != cause.EventID {
		t.Fatalf("causation id = %s, want %s", *effect.CausationID, cause.EventID)
	}
}

func TestDecodePayload(t *testing.T) {
	event, err := NewRootEvent("ThingCreated", "Thing", "thing-1", 1, "run-1", testPayload{Value: "created"})
	if err != nil {
		t.Fatalf("NewRootEvent returned error: %v", err)
	}

	payload, err := DecodePayload[testPayload](event)
	if err != nil {
		t.Fatalf("DecodePayload returned error: %v", err)
	}
	if payload.Value != "created" {
		t.Fatalf("payload value = %q, want %q", payload.Value, "created")
	}
}

func TestValidateRejectsInvalidEnvelope(t *testing.T) {
	validEvent := Event{
		EventID:       uuid.Must(uuid.NewV7()),
		EventType:     "ThingCreated",
		EntityType:    "Thing",
		EntityID:      "thing-1",
		Version:       1,
		CorrelationID: "run-1",
		OccurredAt:    time.Now().UTC(),
		Payload:       json.RawMessage(`{"value":"created"}`),
	}

	tests := []struct {
		name  string
		event Event
	}{
		{
			name: "empty event type",
			event: func() Event {
				event := validEvent
				event.EventType = ""
				return event
			}(),
		},
		{
			name: "empty entity type",
			event: func() Event {
				event := validEvent
				event.EntityType = ""
				return event
			}(),
		},
		{
			name: "empty entity id",
			event: func() Event {
				event := validEvent
				event.EntityID = ""
				return event
			}(),
		},
		{
			name: "zero version",
			event: func() Event {
				event := validEvent
				event.Version = 0
				return event
			}(),
		},
		{
			name: "negative version",
			event: func() Event {
				event := validEvent
				event.Version = -1
				return event
			}(),
		},
		{
			name: "zero occurred at",
			event: func() Event {
				event := validEvent
				event.OccurredAt = time.Time{}
				return event
			}(),
		},
		{
			name: "malformed payload",
			event: func() Event {
				event := validEvent
				event.Payload = json.RawMessage(`{"value":`)
				return event
			}(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := Validate(tt.event); err == nil {
				t.Fatal("Validate returned nil error")
			}
		})
	}
}

func TestValidateAcceptsUnknownNonEmptyNames(t *testing.T) {
	event, err := NewRootEvent("AnyNonEmptyFact", "AnyNonEmptyEntity", "entity-1", 1, "run-1", testPayload{Value: "ok"})
	if err != nil {
		t.Fatalf("NewRootEvent returned error: %v", err)
	}

	if err := Validate(event); err != nil {
		t.Fatalf("Validate returned error: %v", err)
	}
}

func TestRegistryValidatesKnownEventPayload(t *testing.T) {
	event, err := NewRootEvent("ThingCreated", "Thing", "thing-1", 1, "run-1", testPayload{Value: "created"})
	if err != nil {
		t.Fatalf("NewRootEvent returned error: %v", err)
	}

	registry := NewRegistry()
	registry.Register("ThingCreated", func(raw json.RawMessage) error {
		payload, err := DecodePayload[testPayload](Event{Payload: raw})
		if err != nil {
			return err
		}
		if payload.Value == "" {
			return errors.New("value is required")
		}
		return nil
	})

	if err := registry.Validate(event); err != nil {
		t.Fatalf("registry Validate returned error: %v", err)
	}

	event.Payload = json.RawMessage(`{"value":""}`)
	if err := registry.Validate(event); err == nil {
		t.Fatal("registry Validate returned nil error")
	}
}

func TestRegistryAllowsUnknownEventTypesByDefault(t *testing.T) {
	event, err := NewRootEvent("UnknownButValid", "Thing", "thing-1", 1, "run-1", testPayload{Value: "created"})
	if err != nil {
		t.Fatalf("NewRootEvent returned error: %v", err)
	}

	registry := NewRegistry()
	if err := registry.Validate(event); err != nil {
		t.Fatalf("registry Validate returned error: %v", err)
	}
}
