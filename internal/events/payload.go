package events

import (
	"encoding/json"
	"fmt"
)

func DecodePayload[T any](event Event) (T, error) {
	var payload T
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return payload, fmt.Errorf("decode payload: %w", err)
	}

	return payload, nil
}
