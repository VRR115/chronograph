package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type Event struct {
	EventID       uuid.UUID       `json:"event_id"`
	EventType     string          `json:"event_type"`
	EntityType    string          `json:"entity_type"`
	EntityID      string          `json:"entity_id"`
	Version       int             `json:"version"`
	CorrelationID string          `json:"correlation_id,omitempty"`
	CausationID   *uuid.UUID      `json:"causation_id,omitempty"`
	DerivedBy     string          `json:"derived_by,omitempty"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Payload       json.RawMessage `json:"payload"`
}

func NewRootEvent(eventType, entityType, entityID string, version int, correlationID string, payload any) (Event, error) {
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return Event{}, fmt.Errorf("marshal payload: %w", err)
	}
	eventID, err := uuid.NewV7()
	if err != nil {
		return Event{}, fmt.Errorf("create event id: %w", err)
	}

	event := Event{
		EventID:       eventID,
		EventType:     eventType,
		EntityType:    entityType,
		EntityID:      entityID,
		Version:       version,
		CorrelationID: correlationID,
		OccurredAt:    time.Now().UTC(),
		Payload:       payloadJSON,
	}
	if err := Validate(event); err != nil {
		return Event{}, err
	}

	return event, nil
}

func NewDerivedEvent(cause Event, eventType, entityType, entityID string, version int, payload any) (Event, error) {
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return Event{}, fmt.Errorf("marshal payload: %w", err)
	}
	eventID, err := uuid.NewV7()
	if err != nil {
		return Event{}, fmt.Errorf("create event id: %w", err)
	}
	event := Event{

		EventID:       eventID,
		EventType:     eventType,
		EntityType:    entityType,
		EntityID:      entityID,
		Version:       version,
		CorrelationID: cause.CorrelationID,
		CausationID:   &cause.EventID,
		OccurredAt:    time.Now().UTC(),
		Payload:       payloadJSON,
	}
	if err := Validate(event); err != nil {
		return Event{}, err
	}

	return event, nil
}

func Validate(event Event) error {
	switch {
	case event.EventID == uuid.Nil:
		return errors.New("event_id is required")

	case event.EventID.Version() != 7:
		return errors.New("event_id must be UUID v7")

	case event.EventType == "":
		return errors.New("event_type is required")

	case event.EntityType == "":
		return errors.New("entity_type is required")

	case event.EntityID == "":
		return errors.New("entity_id is required")

	case event.Version <= 0:
		return errors.New("version must be greater than zero")

	case event.OccurredAt.IsZero():
		return errors.New("occurred_at is required")

	case !json.Valid(event.Payload):
		return errors.New("payload must be valid JSON")
	}
	return nil
}
