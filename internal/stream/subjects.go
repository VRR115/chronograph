package stream

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/udaykr117/chronograph/internal/events"
)

const (
	SubjectRoot    = "chronograph.events"
	SubjectPattern = "chronograph.events.>"
)

func SubjectFor(event events.Event) (string, error) {
	if err := events.Validate(event); err != nil {
		return "", err
	}

	if err := validateSubjectToken(event.EntityType); err != nil {
		return "", fmt.Errorf("invalid entity_type subject token: %w", err)
	}
	if err := validateSubjectToken(event.EntityID); err != nil {
		return "", fmt.Errorf("invalid entity_id subject token: %w", err)
	}

	return fmt.Sprintf("%s.%s.%s", SubjectRoot, event.EntityType, event.EntityID), nil
}

func validateSubjectToken(token string) error {
	if token == "" {
		return fmt.Errorf("empty token")
	}
	if strings.ContainsAny(token, ".*>/\\") {
		return fmt.Errorf("token contains reserved subject characters")
	}
	for _, r := range token {
		if unicode.IsSpace(r) {
			return fmt.Errorf("token contains whitespace")
		}
	}
	return nil
}
