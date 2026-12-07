package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type SDKWaitForEventRequest struct {
	EventKey   string          `json:"event_key" validate:"required"`
	TimeoutSec int             `json:"timeout_secs,omitempty"`
	NotifyURL  string          `json:"notify_url,omitempty"`
	FilterExpr json.RawMessage `json:"filter_expr,omitempty" doc:"Only an event whose payload matches resolves the wait. The same language as an event subscription filter."`
}

type SDKWaitForEventInput struct {
	RunID string `path:"runID"`
	Body  SDKWaitForEventRequest
}
type SDKWaitForEventOutput struct{ Body any }

func normalizeSDKEventTimeoutSecs(timeoutSecs int) (int, error) {
	if timeoutSecs <= 0 {
		return domain.DefaultEventTimeoutSecs, nil
	}
	if timeoutSecs > domain.MaxEventTimeoutSecs {
		return 0, fmt.Errorf("timeout_secs must be %d seconds or fewer", domain.MaxEventTimeoutSecs)
	}
	return timeoutSecs, nil
}

func (s *Server) handleSDKWaitForEvent(ctx context.Context, input *SDKWaitForEventInput) (*SDKWaitForEventOutput, error) {
	runID := input.RunID
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}
	if errMsg := validateEventKey(req.EventKey); errMsg != "" {
		return nil, huma.Error400BadRequest(errMsg)
	}
	if req.NotifyURL != "" {
		if err := validateURL(req.NotifyURL); err != nil {
			return nil, huma.Error400BadRequest(fmt.Sprintf("notify_url rejected: %s", err.Error()))
		}
	}
	if err := eventfilter.Validate(req.FilterExpr); err != nil {
		return nil, huma.Error400BadRequest(fmt.Sprintf("filter_expr rejected: %s", err.Error()))
	}
	timeoutSecs, timeoutErr := normalizeSDKEventTimeoutSecs(req.TimeoutSec)
	if timeoutErr != nil {
		return nil, huma.Error400BadRequest(timeoutErr.Error())
	}
	run, err := s.tenantRun(ctx, runID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get run")
	}
	if run == nil {
		return nil, huma.Error404NotFound("run not found")
	}
	if run.Status != domain.RunStateRunning {
		return nil, huma.Error409Conflict(fmt.Sprintf("run must be executing to wait for event, current status: %s", run.Status))
	}
	now := time.Now()
	expiresAt := now.Add(time.Duration(timeoutSecs) * time.Second)
	trigger := &domain.EventTrigger{ID: uuid.Must(uuid.NewV7()).String(), EventKey: req.EventKey, ProjectID: run.ProjectID, EnvironmentID: environmentIDFromContext(ctx), SourceType: domain.EventSourceJobRun, JobRunID: run.ID, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: timeoutSecs, RequestedAt: now, ExpiresAt: expiresAt, NotifyURL: req.NotifyURL, FilterExpr: req.FilterExpr}
	if err := s.openSDKWait(ctx, run, trigger); err != nil {
		if errors.Is(err, store.ErrEventKeyConflict) {
			return nil, huma.Error409Conflict("event key already in use")
		}
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, huma.Error500InternalServerError("failed to create event trigger")
	}
	if s.metrics != nil {
		s.metrics.EventTriggersCreated.Add(ctx, 1, metric.WithAttributes(attribute.String("source_type", trigger.SourceType)))
	}
	return &SDKWaitForEventOutput{Body: map[string]any{"status": "waiting", "event_key": req.EventKey, "expires_at": expiresAt, "trigger_id": trigger.ID}}, nil
}

// openSDKWait moves a run to waiting and writes the event it waits on in one transaction, if
// the project has room for another wait.
func (s *Server) openSDKWait(ctx context.Context, run *domain.JobRun, wait *domain.EventTrigger) error {
	return s.withTriggerTx(ctx, nil, func(txCtx context.Context, tx store.DBTX) error {
		err := s.store.UpdateRunStatusScoped(txCtx, runTokenScope(ctx), run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil)
		if err != nil {
			return fmt.Errorf("move run to waiting: %w", err)
		}
		if err := s.admitEventTrigger(txCtx, tx, run.ProjectID); err != nil {
			return err
		}
		if err := s.store.CreateEventTrigger(txCtx, wait); err != nil {
			return fmt.Errorf("create event trigger: %w", err)
		}
		return nil
	})
}
