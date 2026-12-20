package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/store"
)

type SDKWaitForEventRequest struct {
	EventKey   string          `json:"event_key" validate:"required"`
	TimeoutSec int             `json:"timeout_secs,omitempty"`
	NotifyURL  string          `json:"notify_url,omitempty"`
	FilterExpr json.RawMessage `json:"filter_expr,omitempty" doc:"Only an event whose payload matches resolves the wait. The same language as an event subscription filter."`
}

type SDKWaitForEventInput struct {
	RunID string `path:"run_id"`
	Body  SDKWaitForEventRequest
}

// openedWait is the wait that a run opened.
type openedWait struct {
	Status    string    `json:"status"`
	EventKey  string    `json:"event_key"`
	ExpiresAt time.Time `json:"expires_at"`
	TriggerID string    `json:"trigger_id"`
}

type SDKWaitForEventOutput struct{ Body openedWait }

func normalizeSDKEventTimeoutSecs(timeoutSecs int) (int, error) {
	if timeoutSecs <= 0 {
		return domain.DefaultEventTimeoutSecs, nil
	}
	if timeoutSecs > domain.MaxEventTimeoutSecs {
		return 0, fmt.Errorf("timeout_secs must be %d seconds or fewer", domain.MaxEventTimeoutSecs)
	}
	return timeoutSecs, nil
}

//nolint:gocyclo,cyclop // The run token checks and the durable wait stay together.
func (s *Server) handleSDKWaitForEvent(ctx context.Context, input *SDKWaitForEventInput) (*SDKWaitForEventOutput, error) {
	runID := input.RunID
	req := input.Body
	if errMsg := validateCallerEventKey(req.EventKey); errMsg != "" {
		return nil, huma.Error400BadRequest(errMsg)
	}
	if req.NotifyURL != "" {
		if err := s.validateWebhookURL(ctx, req.NotifyURL); err != nil {
			return nil, huma.Error400BadRequest("notify_url rejected: " + err.Error())
		}
	}
	if err := eventfilter.Validate(req.FilterExpr); err != nil {
		return nil, huma.Error400BadRequest("filter_expr rejected: " + err.Error())
	}
	timeoutSecs, timeoutErr := normalizeSDKEventTimeoutSecs(req.TimeoutSec)
	if timeoutErr != nil {
		return nil, huma.Error400BadRequest(timeoutErr.Error())
	}
	run, err := s.tenantRun(ctx, runID)
	if err != nil {
		return nil, internalError("failed to get run", err)
	}
	if run == nil {
		return nil, huma.Error404NotFound("run not found")
	}
	if run.Status != domain.RunStateRunning {
		return nil, huma.Error409Conflict(fmt.Sprintf("run must be executing to wait for event, current status: %s", run.Status))
	}
	waitEnvironment, envErr := s.runWaitEnvironment(ctx, run)
	if envErr != nil {
		return nil, envErr
	}
	now := time.Now()
	expiresAt := now.Add(time.Duration(timeoutSecs) * time.Second)
	trigger := &domain.EventTrigger{ID: domain.NewIDString(), EventKey: req.EventKey, ProjectID: run.ProjectID, EnvironmentID: waitEnvironment, SourceType: domain.EventSourceJobRun, JobRunID: run.ID, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: timeoutSecs, RequestedAt: now, ExpiresAt: expiresAt, NotifyURL: req.NotifyURL, FilterExpr: req.FilterExpr}
	if err := s.openSDKWait(ctx, run, trigger); err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to create event trigger", err)
	}
	if s.metrics != nil {
		s.metrics.EventTriggersCreated.Add(ctx, 1, metric.WithAttributes(attribute.String("source_type", trigger.SourceType)))
	}
	return &SDKWaitForEventOutput{Body: openedWait{Status: "waiting", EventKey: req.EventKey, ExpiresAt: expiresAt, TriggerID: trigger.ID}}, nil
}

// runWaitEnvironment is the environment a wait of the run is recorded in: the environment
// of the run's job, which an event_emit_key step must share to wake the wait. The run token
// carries none, so it comes from the run. A job in no environment gives none.
func (s *Server) runWaitEnvironment(ctx context.Context, run *domain.JobRun) (string, error) {
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return "", internalError("failed to read run environment", err)
	}
	environmentID, err := s.runIntakeStore().GetRunEnvironmentID(ctx, scope, run.ID)
	switch {
	case errors.Is(err, store.ErrRunNotFound):
		return "", huma.Error404NotFound("run not found")
	case err != nil:
		return "", internalError("failed to read run environment", err)
	}
	return environmentID, nil
}

// openSDKWait moves a run to waiting and writes the event it waits on in one transaction, if
// the project has room for another wait.
func (s *Server) openSDKWait(ctx context.Context, run *domain.JobRun, wait *domain.EventTrigger) error {
	return s.inSavepoint(ctx, nil, func(txCtx context.Context, tx store.DBTX) error {
		err := s.runStore().UpdateRunStatusScoped(txCtx, runTokenScope(ctx), run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil)
		if err != nil {
			return fmt.Errorf("move run to waiting: %w", err)
		}
		if err := s.admitEventTrigger(txCtx, tx, run.ProjectID); err != nil {
			return err
		}
		if err := s.eventTriggerStore().CreateEventTrigger(txCtx, wait); err != nil {
			return fmt.Errorf("create event trigger: %w", err)
		}
		return nil
	})
}
