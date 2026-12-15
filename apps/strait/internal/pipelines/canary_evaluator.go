package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
	"strait/internal/store"
)

// canaryMinInterval is the shortest time between a change to a canary and the
// next automatic one, whatever interval the canary asks for.
const canaryMinInterval = 30 * time.Second

// CanaryEvaluationStore is what the evaluator reads and writes.
type CanaryEvaluationStore interface {
	ListDueCanaryDeployments(ctx context.Context, system store.SystemScope, floor time.Duration) ([]domain.CanaryDeployment, error)
	GetCanaryTargetHealth(ctx context.Context, scope store.ProjectScope, canary domain.CanaryDeployment) (domain.CanaryTargetHealth, error)
	MoveCanaryDeployment(ctx context.Context, scope store.ProjectScope, seen domain.CanaryDeployment, trafficPct int, status string, entry domain.AuditEvent) (bool, error)
}

var _ CanaryEvaluationStore = (*store.Queries)(nil)

// CanaryEvaluator promotes or rolls back the pipeline canaries that have auto
// promotion on. Replicas may run it at the same time: each move is written only
// over the canary as it was read.
type CanaryEvaluator struct {
	store  CanaryEvaluationStore
	logger *slog.Logger
}

// NewCanaryEvaluator creates a CanaryEvaluator.
func NewCanaryEvaluator(s CanaryEvaluationStore, logger *slog.Logger) *CanaryEvaluator {
	if logger == nil {
		logger = slog.Default()
	}
	return &CanaryEvaluator{store: s, logger: logger}
}

// Evaluate judges every due canary once. One that fails does not stop the rest.
func (e *CanaryEvaluator) Evaluate(ctx context.Context) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.EvaluateCanaries")
	defer span.End()

	canaries, err := e.store.ListDueCanaryDeployments(ctx, store.NewSystemScope("canary evaluator"), canaryMinInterval)
	if err != nil {
		return fmt.Errorf("list due canaries: %w", err)
	}
	var failed []error
	for i := range canaries {
		canary := &canaries[i]
		if err := e.evaluate(ctx, *canary); err != nil {
			failed = append(failed, fmt.Errorf("canary %s: %w", canary.ID, err))
		}
	}
	return errors.Join(failed...)
}

func (e *CanaryEvaluator) evaluate(ctx context.Context, canary domain.CanaryDeployment) error {
	var config AutoPromoteConfig
	if err := json.Unmarshal(canary.AutoPromote, &config); err != nil {
		return fmt.Errorf("read auto promote config: %w", err)
	}
	scope, err := store.NewProjectScope(canary.ProjectID)
	if err != nil {
		return fmt.Errorf("scope project: %w", err)
	}
	health, err := e.store.GetCanaryTargetHealth(ctx, scope, canary)
	if err != nil {
		return err
	}

	trafficPct, status, action := 0, CanaryRolledBack, domain.AuditActionCanaryDeploymentRolledBack
	switch EvaluateHealth(CanaryHealthCheck{
		TargetRunCount:    health.Runs,
		TargetFailureRate: health.FailureRatePct,
		TargetLatencyP99:  health.LatencyP99,
	}, &config) {
	case CanaryDecisionRollback:
	case CanaryDecisionPromote:
		next := NextPromoteStep(&config, canary.TrafficPct)
		if next < 0 {
			return nil
		}
		trafficPct, status, action = min(next, 100), CanaryActive, domain.AuditActionCanaryDeploymentUpdated
		if trafficPct == 100 {
			status = CanaryCompleted
		}
	case CanaryDecisionHold:
		return nil
	}

	entry, err := canaryMoveEntry(canary, action, trafficPct, health)
	if err != nil {
		return err
	}
	moved, err := e.store.MoveCanaryDeployment(ctx, scope, canary, trafficPct, string(status), entry)
	if err != nil || !moved {
		return err
	}
	e.logger.Info("canary moved on health",
		"canary_id", canary.ID, "pipeline_id", canary.PipelineID, "traffic_pct", trafficPct, "status", status,
		"target_runs", health.Runs, "failure_rate_pct", health.FailureRatePct, "latency_p99", health.LatencyP99)
	return nil
}

// canaryMoveEntry is the Record entry of an automatic move, with the numbers it
// was decided on.
func canaryMoveEntry(canary domain.CanaryDeployment, action string, trafficPct int, health domain.CanaryTargetHealth) (domain.AuditEvent, error) {
	details, err := json.Marshal(map[string]any{
		keyPipelineID:      canary.PipelineID,
		"traffic_pct":      trafficPct,
		"target_runs":      health.Runs,
		"failure_rate_pct": health.FailureRatePct,
		"latency_p99_ms":   health.LatencyP99.Milliseconds(),
	})
	if err != nil {
		return domain.AuditEvent{}, fmt.Errorf("encode audit details: %w", err)
	}
	return domain.AuditEvent{
		ProjectID:    canary.ProjectID,
		ActorID:      actorSystem,
		ActorType:    actorSystem,
		Action:       action,
		ResourceType: "canary_deployment",
		ResourceID:   canary.ID,
		Details:      details,
	}, nil
}
