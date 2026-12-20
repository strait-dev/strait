package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

type SDKCompleteRequest struct {
	Result json.RawMessage `json:"result,omitempty"`
	// ResultRef is a value the run uploaded, in place of result.
	ResultRef *domain.ValueRef `json:"result_ref,omitempty"`
}
type SDKCompleteInput struct {
	RunID string `path:"run_id"`
	Body  SDKCompleteRequest
}
type SDKCompleteOutput struct{ Body *domain.JobRun }

func (s *Server) handleSDKComplete(ctx context.Context, input *SDKCompleteInput) (*SDKCompleteOutput, error) {
	runID := input.RunID
	req := input.Body
	if s.config != nil && s.config.MaxResultSize > 0 && int64(len(req.Result)) > s.config.MaxResultSize {
		return nil, huma.Error413RequestEntityTooLarge(fmt.Sprintf("result size %d exceeds maximum %d bytes", len(req.Result), s.config.MaxResultSize))
	}
	if err := checkValueRef("result_ref", req.ResultRef, req.Result); err != nil {
		return nil, err
	}
	run, err := s.tenantRun(ctx, runID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to get run", err)
	}
	if err := s.checkRunResultSchema(ctx, run.JobID, req.Result); err != nil {
		return nil, err
	}
	if err := s.takeRunResult(ctx, run, req.ResultRef); err != nil {
		return nil, err
	}
	if ref := s.storeRunResult(ctx, run, req.Result); ref != nil {
		req.Result, req.ResultRef = nil, ref
	}
	fields := completionFields(req, time.Now())
	err = s.sdkStore().UpdateRunStatusForActiveRunScoped(ctx, runTokenScope(ctx), runID, run.Status, domain.RunStateCompleted, fields, runTokenAttemptFromContext(ctx))
	if err != nil {
		return nil, s.completeRunError(ctx, runID, err)
	}
	s.notifyPipelineOfCompletion(ctx, run, req.Result, req.ResultRef)
	updatedRun, err := s.tenantRun(ctx, runID)
	if err != nil {
		return nil, internalError("failed to get updated run", err)
	}
	return &SDKCompleteOutput{Body: updatedRun}, nil
}

func completionFields(req SDKCompleteRequest, now time.Time) map[string]any {
	fields := map[string]any{fieldFinishedAt: now}
	if len(req.Result) > 0 {
		fields["result"] = req.Result
	}
	if req.ResultRef != nil {
		fields["result_ref"] = req.ResultRef
	}
	return fields
}

// checkRunResultSchema holds a result to the job's schema, when it has one.
func (s *Server) checkRunResultSchema(ctx context.Context, jobID string, result json.RawMessage) error {
	if len(result) == 0 {
		return nil
	}
	job, err := s.tenantJob(ctx, jobID)
	if err != nil || job == nil || len(job.ResultSchema) == 0 {
		return nil //nolint:nilerr // a job that cannot be read does not block the completion
	}
	if schemaErr := validatePayloadAgainstSchema(result, job.ResultSchema); schemaErr != nil {
		return &typedAPIError{
			status: http.StatusUnprocessableEntity,
			apiError: APIError{
				Code:    "result_schema_validation_failed",
				Message: "result schema validation failed",
				Details: []string{schemaErr.Error()},
			},
		}
	}
	return nil
}

func (s *Server) completeRunError(ctx context.Context, runID string, err error) error {
	slog.ErrorContext(ctx, "failed to complete run", fieldRunID, runID, fieldError, err)
	if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
		return sdkErr
	}
	return internalError("failed to update run", err)
}

// notifyPipelineOfCompletion moves the step of a run that ended with result. run is the row as it was
// before, so the result is given to it: the next step reads it from here.
func (s *Server) notifyPipelineOfCompletion(ctx context.Context, run *domain.JobRun, result json.RawMessage, ref *domain.ValueRef) {
	if s.pipelineCallback == nil {
		return
	}
	now := time.Now()
	completedRun := *run
	completedRun.Status = domain.RunStateCompleted
	completedRun.FailureReason = ""
	completedRun.FinishedAt = &now
	completedRun.Result, completedRun.ResultRef = result, ref
	if err := s.pipelineCallback.OnJobRunTerminal(ctx, &completedRun); err != nil {
		slog.ErrorContext(ctx, "pipeline callback failed", fieldRunID, run.ID, fieldError, err)
	}
}

type SDKFailRequest struct {
	Error string `json:"error" validate:"required"`
}
type SDKFailInput struct {
	RunID string `path:"run_id"`
	Body  SDKFailRequest
}
type SDKFailOutput struct{ Body *domain.JobRun }

func (s *Server) handleSDKFail(ctx context.Context, input *SDKFailInput) (*SDKFailOutput, error) {
	runID := input.RunID
	req := input.Body
	run, err := s.tenantRun(ctx, runID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to get run", err)
	}
	now := time.Now()
	failFields := map[string]any{
		fieldFinishedAt:  now,
		fieldError:       req.Error,
		"failure_reason": domain.FailureReasonJobError,
	}
	err = s.sdkStore().UpdateRunStatusForActiveRunScoped(ctx, runTokenScope(ctx), runID, run.Status, domain.RunStateFailed, failFields, runTokenAttemptFromContext(ctx))
	if err != nil {
		slog.ErrorContext(ctx, "failed to fail run", fieldRunID, runID, fieldError, err)
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to update run", err)
	}
	if s.pipelineCallback != nil {
		failedRun := *run
		failedRun.Status = domain.RunStateFailed
		failedRun.Error = req.Error
		failedRun.FailureReason = domain.FailureReasonJobError
		failedRun.FinishedAt = &now
		if cbErr := s.pipelineCallback.OnJobRunTerminal(ctx, &failedRun); cbErr != nil {
			slog.ErrorContext(ctx, "pipeline callback failed", fieldRunID, runID, fieldError, cbErr)
		}
	}
	updatedRun, err := s.tenantRun(ctx, runID)
	if err != nil {
		return nil, internalError("failed to get updated run", err)
	}
	return &SDKFailOutput{Body: updatedRun}, nil
}

type SDKSpawnRequest struct {
	JobSlug   string          `json:"job_slug" validate:"required"`
	ProjectID string          `json:"project_id" required:"false" validate:"required" doc:"The project of the caller when it is left out"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	// PayloadRef is a value the parent uploaded or refers to, in place of payload. The child gets a copy.
	PayloadRef       *domain.ValueRef `json:"payload_ref,omitempty"`
	AwaitCompletion  bool             `json:"await_completion,omitempty"`
	AwaitTimeoutSecs int              `json:"await_timeout_secs,omitempty"`
	TargetAPIKey     string           `json:"target_api_key,omitempty"`
}
type SDKSpawnInput struct {
	RunID string `path:"run_id"`
	Body  SDKSpawnRequest
}

// spawnedRun is the run that a run started, and what its parent waits for when it asked to.
type spawnedRun struct {
	ID              string              `json:"id"`
	JobID           string              `json:"job_id"`
	ProjectID       string              `json:"project_id"`
	Status          domain.RunStateName `json:"status"`
	ParentRunID     string              `json:"parent_run_id"`
	TriggeredBy     string              `json:"triggered_by"`
	AwaitCompletion bool                `json:"await_completion,omitempty"`
	AwaitEventKey   string              `json:"await_event_key,omitempty"`
}

type SDKSpawnOutput struct{ Body spawnedRun }

//nolint:gocognit,nestif,gocyclo,maintidx,cyclop // The cross-project key checks and the admission of the child run stay whole.
func (s *Server) handleSDKSpawn(ctx context.Context, input *SDKSpawnInput) (*SDKSpawnOutput, error) {
	parentRunID := input.RunID
	req := input.Body
	if err := checkValueRef("payload_ref", req.PayloadRef, req.Payload); err != nil {
		return nil, err
	}
	parentRun, err := s.tenantRun(ctx, parentRunID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("parent run not found")
		}
		return nil, internalError("failed to get parent run", err)
	}
	if parentRun == nil {
		return nil, huma.Error404NotFound("parent run not found")
	}
	isCrossProject := req.ProjectID != parentRun.ProjectID
	var targetAPIKey *domain.APIKey
	if isCrossProject {
		if req.TargetAPIKey == "" {
			return nil, huma.Error400BadRequest("target_api_key is required for cross-project spawn")
		}
		keyHash := hashAPIKey(req.TargetAPIKey)
		apiKey, keyErr := s.lookupAPIKeyForAuth(ctx, keyHash)
		if keyErr != nil {
			return nil, huma.Error401Unauthorized("invalid target api key")
		}
		targetAPIKey = apiKey
		if apiKey.LifetimeAt(s.authNow()) != domain.KeyLive {
			return nil, huma.Error401Unauthorized("invalid target api key")
		}
		if apiKey.ProjectID != req.ProjectID {
			return nil, huma.Error403Forbidden("target api key does not belong to the specified project")
		}
		if !domain.HasScope(apiKey.Scopes, domain.PermissionJobsTrigger) {
			return nil, huma.Error403Forbidden("target api key cannot trigger jobs")
		}
	}
	// The whole project: a cross-project spawn checks the target key's
	// environment against the job below.
	targetScope, err := requestProjectScope(req.ProjectID)
	if err != nil {
		return nil, err
	}
	job, err := s.jobStore().GetJobBySlug(ctx, targetScope, req.JobSlug)
	if err != nil {
		return nil, lookupError(err, store.ErrJobNotFound, "job not found", "failed to get job")
	}
	if job == nil {
		return nil, huma.Error404NotFound("job not found")
	}
	if isCrossProject {
		if err := requireAPIKeyEnvironmentMatch(targetAPIKey, job.EnvironmentID); err != nil {
			return nil, huma.Error404NotFound("job not found")
		}
	}
	if err := validateRunCreationJobID(job.ID); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	awaitTimeoutSecs := 0
	if req.AwaitCompletion {
		var timeoutErr error
		awaitTimeoutSecs, timeoutErr = normalizeSDKEventTimeoutSecs(req.AwaitTimeoutSecs)
		if timeoutErr != nil {
			return nil, huma.Error400BadRequest("await_" + timeoutErr.Error())
		}
	}
	run := runs.NewRun(job, runs.Spec{
		Run: domain.JobRun{
			Payload: req.Payload, TriggeredBy: domain.TriggerSpawn, ParentRunID: parentRunID,
			Metadata: childRunTrace(ctx, parentRun),
		},
	})
	var wait *domain.EventTrigger
	if req.AwaitCompletion {
		waitEnvironment, envErr := s.runWaitEnvironment(ctx, parentRun)
		if envErr != nil {
			return nil, envErr
		}
		now := time.Now()
		wait = &domain.EventTrigger{
			ID:            domain.NewIDString(),
			ProjectID:     parentRun.ProjectID,
			EnvironmentID: waitEnvironment,
			SourceType:    domain.EventSourceJobRun,
			JobRunID:      parentRun.ID,
			Status:        domain.EventTriggerStatusWaiting,
			TimeoutSecs:   awaitTimeoutSecs,
			RequestedAt:   now,
			ExpiresAt:     now.Add(time.Duration(awaitTimeoutSecs) * time.Second),
			TriggerType:   fieldEvent,
		}
	}
	err = s.createChildRun(ctx, childRun{
		parent:  parentRun,
		job:     job,
		run:     run,
		wait:    wait,
		failure: "failed to enqueue child run",

		payloadRef: req.PayloadRef,
	})
	if err != nil {
		return nil, err
	}
	if wait != nil && s.metrics != nil {
		s.metrics.EventTriggersCreated.Add(ctx, 1, metric.WithAttributes(
			attribute.String("source_type", wait.SourceType),
		))
	}
	spawned := spawnedRun{
		ID:          run.ID,
		JobID:       run.JobID,
		ProjectID:   run.ProjectID,
		Status:      run.Status,
		ParentRunID: run.ParentRunID,
		TriggeredBy: run.TriggeredBy,
	}
	if wait != nil {
		spawned.AwaitCompletion = true
		spawned.AwaitEventKey = wait.EventKey
	}
	return &SDKSpawnOutput{Body: spawned}, nil
}

func requireAPIKeyEnvironmentMatch(apiKey *domain.APIKey, resourceEnvironmentID string) error {
	if apiKey == nil || apiKey.EnvironmentID == "" {
		return nil
	}
	if apiKey.EnvironmentID != resourceEnvironmentID {
		return errEnvironmentMismatch
	}
	return nil
}

type SDKContinueRequest struct {
	Payload json.RawMessage `json:"payload,omitempty"`
	// PayloadRef is a value the run uploaded or refers to, in place of payload.
	PayloadRef *domain.ValueRef `json:"payload_ref,omitempty"`
}
type SDKContinueInput struct {
	RunID string `path:"run_id"`
	Body  SDKContinueRequest
}
type SDKContinueOutput struct{ Body *domain.JobRun }

func (s *Server) handleSDKContinue(ctx context.Context, input *SDKContinueInput) (*SDKContinueOutput, error) {
	parentRunID := input.RunID
	req := input.Body
	if err := checkValueRef("payload_ref", req.PayloadRef, req.Payload); err != nil {
		return nil, err
	}
	parentRun, err := s.tenantRun(ctx, parentRunID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to get run", err)
	}
	if !canContinueSDKParentRun(parentRun.Status) {
		return nil, huma.Error409Conflict("run must be running or waiting to continue")
	}
	job, err := s.tenantJob(ctx, parentRun.JobID)
	if err != nil {
		return nil, internalError("failed to get job", err)
	}
	if err := validateRunCreationJobID(job.ID); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	payload, payloadRef, inherited := req.Payload, req.PayloadRef, false
	if len(payload) == 0 && payloadRef == nil {
		payload, payloadRef = parentRun.Payload, parentRun.PayloadRef
		inherited = true
	}
	continuationRun := runs.NewRun(job, runs.Spec{
		Run: domain.JobRun{
			Payload:        payload,
			TriggeredBy:    domain.TriggerManual,
			ContinuationOf: parentRunID,
			Priority:       parentRun.Priority,
			Metadata:       childRunTrace(ctx, parentRun),
		},
	})
	err = s.createChildRun(ctx, childRun{
		parent:  parentRun,
		job:     job,
		run:     continuationRun,
		failure: "failed to enqueue continuation run",

		payloadRef:       payloadRef,
		payloadInherited: inherited,
	})
	if err != nil {
		return nil, err
	}
	return &SDKContinueOutput{Body: continuationRun}, nil
}

// childRunTrace is the metadata that puts a child run in the trace of its parent. A customer who sends the
// trace header of the call back gets the span of this request, which is in that trace; for any other request
// it is the span that created the parent.
func childRunTrace(ctx context.Context, parent *domain.JobRun) map[string]string {
	parentTrace := domain.RunTraceID(parent.Metadata)
	if parentTrace != "" && domain.TraceID(store.Traceparent(ctx)) != parentTrace {
		return store.CopyRunTrace(parent.Metadata, nil) //nolint:contextcheck // The trace of the parent, not that of the request.
	}
	return store.WithRunTrace(ctx, nil)
}

func canContinueSDKParentRun(status domain.RunStateName) bool {
	switch status {
	case domain.RunStateRunning, domain.RunStateWaiting:
		return true
	default:
		return false
	}
}
