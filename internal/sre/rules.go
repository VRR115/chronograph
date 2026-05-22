// Package sre contains the hand-coded rules that model the SRE incident
// propagation demo domain. They wire into the generic rules engine via
// SRERules(). The split keeps internal/rules domain-agnostic.
package sre

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/udaykr117/chronograph/internal/events"
	"github.com/udaykr117/chronograph/internal/rules"
)

// SRERules returns the six hand-coded rules that model the SRE incident
// propagation domain. They cover topology assertion (Assert), causal event
// derivation (Derive), and edge closure on recovery (Close).
func SRERules() []rules.Rule {
	return []rules.Rule{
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
func ServiceDependsOnRule() rules.Rule {
	type payload struct {
		DependsOn string `json:"depends_on"`
	}
	return rules.Rule{
		Name:       "service_depends_on",
		Confidence: 1.0,
		Match: func(_ context.Context, e events.Event, _ *rules.History) (bool, error) {
			if e.EventType != "ServiceRegistered" {
				return false, nil
			}
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return false, fmt.Errorf("service_depends_on payload: %w", err)
			}
			return p.DependsOn != "", nil
		},
		Assert: func(_ context.Context, e events.Event, _ *rules.History) ([]rules.EdgeAssertion, error) {
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return nil, err
			}
			return []rules.EdgeAssertion{
				{FromID: e.EntityID, ToID: p.DependsOn, Relationship: "depends_on"},
			}, nil
		},
	}
}

// GatewayMonitorsServicesRule asserts a monitors edge for each entry in a
// ServiceRegistered.monitors array (e.g., gateway → [payment-api, auth-api]).
func GatewayMonitorsServicesRule() rules.Rule {
	type payload struct {
		Monitors []string `json:"monitors"`
	}
	return rules.Rule{
		Name:       "gateway_monitors_services",
		Confidence: 1.0,
		Match: func(_ context.Context, e events.Event, _ *rules.History) (bool, error) {
			if e.EventType != "ServiceRegistered" {
				return false, nil
			}
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return false, fmt.Errorf("gateway_monitors_services payload: %w", err)
			}
			return len(p.Monitors) > 0, nil
		},
		Assert: func(_ context.Context, e events.Event, _ *rules.History) ([]rules.EdgeAssertion, error) {
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return nil, err
			}
			out := make([]rules.EdgeAssertion, 0, len(p.Monitors))
			for _, target := range p.Monitors {
				out = append(out, rules.EdgeAssertion{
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
func DBLatencyTriggersDependentsRule() rules.Rule {
	type payload struct {
		Metric string `json:"metric"`
	}
	return rules.Rule{
		Name:       "db_latency_triggers_dependents",
		Confidence: 0.85,
		Match: func(_ context.Context, e events.Event, _ *rules.History) (bool, error) {
			if e.EventType != "MetricThresholdBreached" {
				return false, nil
			}
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return false, fmt.Errorf("db_latency_triggers_dependents payload: %w", err)
			}
			return p.Metric == "p99_query_latency_ms", nil
		},
		Assert: func(ctx context.Context, e events.Event, h *rules.History) ([]rules.EdgeAssertion, error) {
			dependents, err := h.Dependents(ctx, e.EntityID, "depends_on")
			if err != nil {
				return nil, err
			}
			out := make([]rules.EdgeAssertion, 0, len(dependents))
			for _, dep := range dependents {
				out = append(out, rules.EdgeAssertion{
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
func RetryStormTriggersDownstreamRule() rules.Rule {
	return rules.Rule{
		Name:       "retry_storm_triggers_downstream",
		Confidence: 0.9,
		Match: func(_ context.Context, e events.Event, _ *rules.History) (bool, error) {
			return e.EventType == "RetryStormDetected", nil
		},
		Assert: func(ctx context.Context, e events.Event, h *rules.History) ([]rules.EdgeAssertion, error) {
			dependents, err := h.Dependents(ctx, e.EntityID, "depends_on")
			if err != nil {
				return nil, err
			}
			out := make([]rules.EdgeAssertion, 0, len(dependents))
			for _, dep := range dependents {
				out = append(out, rules.EdgeAssertion{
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
func RecoveryClosesTriggersRule() rules.Rule {
	recoveryTypes := map[string]bool{
		"MetricRecovered":   true,
		"HealthCheckPassed": true,
		"UpstreamRecovered": true,
		"QueueDrained":      true,
		"AlertResolved":     true,
	}
	return rules.Rule{
		Name:       "recovery_closes_triggers",
		Confidence: 1.0,
		Match: func(_ context.Context, e events.Event, _ *rules.History) (bool, error) {
			return recoveryTypes[e.EventType], nil
		},
		Close: func(_ context.Context, e events.Event, _ *rules.History) ([]rules.EdgeClosure, error) {
			return []rules.EdgeClosure{
				{FromID: e.EntityID, Relationship: "triggers"},
			}, nil
		},
	}
}

// CascadeRiskRule derives a CascadeRiskDetected event on a fresh incident
// entity whenever a HealthCheckFailed reports consecutive_failures >= 3.
func CascadeRiskRule() rules.Rule {
	type payload struct {
		ConsecutiveFailures int    `json:"consecutive_failures"`
		Check               string `json:"check"`
	}
	return rules.Rule{
		Name:       "cascade_risk_detection",
		Confidence: 0.75,
		Match: func(_ context.Context, e events.Event, _ *rules.History) (bool, error) {
			if e.EventType != "HealthCheckFailed" {
				return false, nil
			}
			var p payload
			if err := json.Unmarshal(e.Payload, &p); err != nil {
				return false, fmt.Errorf("cascade_risk_detection payload: %w", err)
			}
			return p.ConsecutiveFailures >= 3, nil
		},
		Derive: func(_ context.Context, e events.Event, _ *rules.History) ([]rules.DerivedEventSpec, error) {
			var p payload
			_ = json.Unmarshal(e.Payload, &p)
			incidentID := fmt.Sprintf("incident-%s", e.EventID.String()[:8])
			return []rules.DerivedEventSpec{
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
