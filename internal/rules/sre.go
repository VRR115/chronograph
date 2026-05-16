package rules

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/udaykr117/chronograph/internal/events"
)

// SRERules returns the five hand-coded rules that model the SRE incident
// propagation domain. They cover both static topology declarations (Assert) and
// derived causal events (Derive).
func SRERules() []Rule {
	return []Rule{
		ServiceDependsOnRule(),
		GatewayMonitorsServicesRule(),
		DBLatencyTriggersDependentsRule(),
		RetryStormTriggersDownstreamRule(),
		CascadeRiskRule(),
		RecoveryClosesTriggersRule(),
	}
}

// ServiceDependsOnRule asserts a depends_on edge when a ServiceRegistered event
// declares a depends_on field.
func ServiceDependsOnRule() Rule {
	type payload struct {
		DependsOn string `json:"depends_on"`
	}
	return Rule{
		Name:       "service_depends_on",
		Confidence: 1.0,
		Match: func(_ context.Context, e events.Event, _ *History) (bool, error) {
			if e.EventType != "ServiceRegistered" {
				return false, nil
			}
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return false, nil
			}
			return p.DependsOn != "", nil
		},
		Assert: func(_ context.Context, e events.Event, _ *History) ([]EdgeAssertion, error) {
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return nil, err
			}
			return []EdgeAssertion{
				{FromID: e.EntityID, ToID: p.DependsOn, Relationship: "depends_on"},
			}, nil
		},
	}
}

// GatewayMonitorsServicesRule asserts a monitors edge for each entry in a
// ServiceRegistered.monitors array (e.g., gateway → [payment-api, auth-api]).
func GatewayMonitorsServicesRule() Rule {
	type payload struct {
		Monitors []string `json:"monitors"`
	}
	return Rule{
		Name:       "gateway_monitors_services",
		Confidence: 1.0,
		Match: func(_ context.Context, e events.Event, _ *History) (bool, error) {
			if e.EventType != "ServiceRegistered" {
				return false, nil
			}
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return false, nil
			}
			return len(p.Monitors) > 0, nil
		},
		Assert: func(_ context.Context, e events.Event, _ *History) ([]EdgeAssertion, error) {
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return nil, err
			}
			out := make([]EdgeAssertion, 0, len(p.Monitors))
			for _, target := range p.Monitors {
				out = append(out, EdgeAssertion{
					FromID:       e.EntityID,
					ToID:         target,
					Relationship: "monitors",
				})
			}
			return out, nil
		},
	}
}

// DBLatencyTriggersDependentsRule asserts triggers edges from a database (or
// any service) whose latency metric breaches threshold to every entity that
// depends_on it.
func DBLatencyTriggersDependentsRule() Rule {
	type payload struct {
		Metric string `json:"metric"`
	}
	return Rule{
		Name:       "db_latency_triggers_dependents",
		Confidence: 0.85,
		Match: func(_ context.Context, e events.Event, _ *History) (bool, error) {
			if e.EventType != "MetricThresholdBreached" {
				return false, nil
			}
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return false, nil
			}
			return p.Metric == "p99_query_latency_ms", nil
		},
		Assert: func(ctx context.Context, e events.Event, h *History) ([]EdgeAssertion, error) {
			dependents, err := h.Dependents(ctx, e.EntityID, "depends_on")
			if err != nil {
				return nil, err
			}
			out := make([]EdgeAssertion, 0, len(dependents))
			for _, dep := range dependents {
				out = append(out, EdgeAssertion{
					FromID:       e.EntityID,
					ToID:         dep,
					Relationship: "triggers",
				})
			}
			return out, nil
		},
	}
}

// RetryStormTriggersDownstreamRule asserts triggers edges from a service in a
// retry storm to anything that depends_on it (typically a queue or worker).
func RetryStormTriggersDownstreamRule() Rule {
	return Rule{
		Name:       "retry_storm_triggers_downstream",
		Confidence: 0.9,
		Match: func(_ context.Context, e events.Event, _ *History) (bool, error) {
			return e.EventType == "RetryStormDetected", nil
		},
		Assert: func(ctx context.Context, e events.Event, h *History) ([]EdgeAssertion, error) {
			dependents, err := h.Dependents(ctx, e.EntityID, "depends_on")
			if err != nil {
				return nil, err
			}
			out := make([]EdgeAssertion, 0, len(dependents))
			for _, dep := range dependents {
				out = append(out, EdgeAssertion{
					FromID:       e.EntityID,
					ToID:         dep,
					Relationship: "triggers",
				})
			}
			return out, nil
		},
	}
}

// RecoveryClosesTriggersRule stamps valid_to on all active `triggers` edges
// outgoing from an entity when that entity reports recovery — turns the
// causality graph into a time-bounded record instead of monotonically growing.
// Match fires for: MetricRecovered, HealthCheckPassed, UpstreamRecovered,
// QueueDrained, AlertResolved.
func RecoveryClosesTriggersRule() Rule {
	recoveryTypes := map[string]bool{
		"MetricRecovered":   true,
		"HealthCheckPassed": true,
		"UpstreamRecovered": true,
		"QueueDrained":      true,
		"AlertResolved":     true,
	}
	return Rule{
		Name:       "recovery_closes_triggers",
		Confidence: 1.0,
		Match: func(_ context.Context, e events.Event, _ *History) (bool, error) {
			return recoveryTypes[e.EventType], nil
		},
		Close: func(_ context.Context, e events.Event, _ *History) ([]EdgeClosure, error) {
			return []EdgeClosure{
				{FromID: e.EntityID, Relationship: "triggers"},
			}, nil
		},
	}
}

// CascadeRiskRule derives a CascadeRiskDetected event on a fresh incident
// entity whenever a HealthCheckFailed reports consecutive_failures >= 3. The
// derived event lands on a unique entity (incident-<eventID>) so it never
// conflicts with the cause service's version chain.
func CascadeRiskRule() Rule {
	type payload struct {
		ConsecutiveFailures int    `json:"consecutive_failures"`
		Check               string `json:"check"`
	}
	return Rule{
		Name:       "cascade_risk_detection",
		Confidence: 0.75,
		Match: func(_ context.Context, e events.Event, _ *History) (bool, error) {
			if e.EventType != "HealthCheckFailed" {
				return false, nil
			}
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return false, nil
			}
			return p.ConsecutiveFailures >= 3, nil
		},
		Derive: func(_ context.Context, e events.Event, _ *History) ([]DerivedEventSpec, error) {
			var p payload
			_ = json.Unmarshal(e.Payload, &p)
			incidentID := fmt.Sprintf("incident-%s", e.EventID.String()[:8])
			return []DerivedEventSpec{
				{
					EventType:  "CascadeRiskDetected",
					EntityType: "incident",
					EntityID:   incidentID,
					Payload: map[string]any{
						"source_service":       e.EntityID,
						"source_event_id":      e.EventID.String(),
						"consecutive_failures": p.ConsecutiveFailures,
						"check":                p.Check,
						"status":               "open",
					},
				},
			}, nil
		},
	}
}
