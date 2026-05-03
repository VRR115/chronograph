package events

import (
	"encoding/json"
	"fmt"
)

type PayloadValidator func(json.RawMessage) error

type Registry struct {
	validators map[string]PayloadValidator
}

func NewRegistry() *Registry {
	return &Registry{validators: make(map[string]PayloadValidator)}
}

func (r *Registry) Register(eventType string, validator PayloadValidator) {
	if r.validators == nil {
		r.validators = make(map[string]PayloadValidator)
	}
	r.validators[eventType] = validator
}

func (r *Registry) Validate(event Event) error {
	if err := Validate(event); err != nil {
		return err
	}
	if r == nil {
		return nil
	}

	validator, ok := r.validators[event.EventType]
	if !ok || validator == nil {
		return nil
	}
	if err := validator(event.Payload); err != nil {
		return fmt.Errorf("validate payload for %s: %w", event.EventType, err)
	}

	return nil
}
