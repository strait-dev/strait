package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// GetRunInput is the typed input for getting a single run.
type GetRunInput struct {
	RunID string `path:"runID"`
}

// GetRunOutput is the typed output for getting a single run.
type GetRunOutput struct {
	Body *domain.JobRun
}

func (s *Server) handleGetRun(ctx context.Context, input *GetRunInput) (*GetRunOutput, error) {
	run, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	return &GetRunOutput{Body: run}, nil
}

// ListRunsInput is the typed input for listing runs.
type ListRunsInput struct {
	Status          string   `query:"status"`
	Statuses        []string `query:"statuses"`
	TagKey          string   `query:"tag_key"`
	TagValue        string   `query:"tag_value"`
	MetadataKey     string   `query:"metadata_key"`
	MetadataValue   string   `query:"metadata_value"`
	TriggeredBy     string   `query:"triggered_by"`
	BatchID         string   `query:"batch_id"`
	JobID           string   `query:"job_id" doc:"Lists only the runs of this job. A job of another project lists nothing."`
	PayloadContains string   `query:"payload_contains"`
	ExecutionMode   string   `query:"execution_mode"`
	FailureReason   string   `query:"failure_reason"`
	Limit           string   `query:"limit"`
	Cursor          string   `query:"cursor"`
}

// ListRunsOutput is the typed output for listing runs.
type ListRunsOutput struct {
	Body RunListResponse
}

func (s *Server) handleListRuns(ctx context.Context, input *ListRunsInput) (*ListRunsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	query, err := newListRunsQuery(input)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}

	var (
		runs    []domain.JobRun
		listErr error
	)
	if query.usesFilteredStorePath(environmentIDFromContext(ctx)) {
		runs, listErr = s.listRunsWithFilters(
			ctx,
			scope,
			query.statusQuery,
			query.statuses,
			query.tagKey,
			query.tagValue,
			query.metadataKey,
			query.metadataValue,
			query.triggeredBy,
			query.batchID,
			query.jobID,
			query.payloadContains,
			query.executionMode,
			query.failureReason,
			query.limit+1,
			query.cursor,
		)
	} else {
		runs, listErr = s.store.ListRunsByProjectScoped(ctx, scope, query.statusQuery, query.metadataKey, query.metadataValue, query.triggeredBy, query.batchID, query.jobID, query.payloadContains, query.executionMode, query.failureReason, query.limit+1, query.cursor)
	}
	if listErr != nil {
		return nil, huma.Error500InternalServerError("failed to list runs")
	}

	return &ListRunsOutput{Body: runListPage(runs, query.limit)}, nil
}

func buildRunStatusFilter(status string, statuses []string) (map[domain.RunStateName]struct{}, *domain.RunStateName, error) {
	if status == "" && len(statuses) == 0 {
		return nil, nil, nil
	}

	filter := make(map[domain.RunStateName]struct{}, 1+len(statuses))
	addStatus := func(raw string) error {
		parsed, err := domain.ParseRunState(raw)
		if err != nil {
			return huma.Error400BadRequest("status is invalid")
		}
		filter[parsed] = struct{}{}
		return nil
	}

	if status != "" {
		if err := addStatus(status); err != nil {
			return nil, nil, err
		}
	}
	for _, raw := range statuses {
		if err := addStatus(raw); err != nil {
			return nil, nil, err
		}
	}

	if len(filter) == 1 {
		for parsed := range filter {
			single := parsed
			return filter, &single, nil
		}
	}

	return filter, nil, nil
}

// moveRunForRequest moves a run the handler has already checked, with the write kept to the
// caller's scope.
func (s *Server) moveRunForRequest(ctx context.Context, run *domain.JobRun, from, to domain.RunStateName, fields map[string]any) error {
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return err
	}
	return s.store.UpdateRunStatusScoped(ctx, scope, run.ID, from, to, fields)
}

// CancelRunInput is the typed input for canceling a run.
type CancelRunInput struct {
	RunID string `path:"runID"`
}

// CancelRunOutput is the typed output for canceling a run.
type CancelRunOutput struct {
	Body *domain.JobRun
}

// cancelMoveAttempts bounds how often a cancel re-reads a run that moved
// between the read and the move, for example a queued run a worker claims.
const cancelMoveAttempts = 3

func (s *Server) handleCancelRun(ctx context.Context, input *CancelRunInput) (*CancelRunOutput, error) {
	run, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	if run.Status.IsFinal() {
		return cancelOfFinalRun(run)
	}

	for attempt := 1; ; attempt++ {
		err := s.moveRunForRequest(ctx, run, run.Status, domain.RunStateCanceled, map[string]any{
			"finished_at": time.Now(),
			"error":       "canceled by user",
		})
		if err == nil {
			break
		}
		// The run may have finished, been canceled, or moved on, for example
		// a queued run a worker claimed, since it was read.
		current, getErr := s.tenantRun(ctx, run.ID)
		if getErr == nil && current.Status.IsFinal() {
			return cancelOfFinalRun(current)
		}
		if getErr != nil || current.Status == run.Status || attempt >= cancelMoveAttempts {
			return nil, huma.Error409Conflict("failed to cancel run")
		}
		run = current
	}

	if s.workflowCallback != nil {
		canceledRun := *run
		canceledRun.Status = domain.RunStateCanceled
		canceledRun.Error = "canceled by user"
		if cbErr := s.workflowCallback.OnJobRunTerminal(ctx, &canceledRun); cbErr != nil {
			slog.Error("workflow callback failed", "error", cbErr)
		}
	}

	childScope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	canceledCount := s.cancelChildRunsRecursive(ctx, childScope, run.ID)
	if canceledCount > 0 && s.metrics != nil {
		s.metrics.ChildCancellationsTotal.Add(ctx, canceledCount)
	}

	updatedRun, err := s.tenantRun(ctx, run.ID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get updated run")
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunCancelled, "run", run.ID, map[string]any{
		"job_id":            run.JobID,
		"previous_status":   string(run.Status),
		"children_canceled": canceledCount,
	})

	return &CancelRunOutput{Body: updatedRun}, nil
}

// cancelOfFinalRun answers a cancel of a finished run. Canceling a canceled run
// again returns it unchanged.
func cancelOfFinalRun(run *domain.JobRun) (*CancelRunOutput, error) {
	if run.Status == domain.RunStateCanceled {
		return &CancelRunOutput{Body: run}, nil
	}
	return nil, invalidRunState(run.Status, runOperationCancel)
}

// GetRunDependencyStatusInput is the typed input for getting run dependency status.
type GetRunDependencyStatusInput struct {
	RunID string `path:"runID"`
}

// GetRunDependencyStatusOutput is the typed output for getting run dependency status.
type GetRunDependencyStatusOutput struct {
	Body map[string]any
}

func (s *Server) handleGetRunDependencyStatus(ctx context.Context, input *GetRunDependencyStatusInput) (*GetRunDependencyStatusOutput, error) {
	run, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	deps, err := s.listCachedJobDependencies(ctx, scope, run.JobID, 1000)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list job dependencies")
	}

	satisfied, err := s.store.AreJobDependenciesSatisfied(ctx, run)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to evaluate dependencies")
	}

	return &GetRunDependencyStatusOutput{Body: map[string]any{
		"run_id":                 run.ID,
		"job_id":                 run.JobID,
		"status":                 string(run.Status),
		"dependencies":           deps,
		"dependencies_satisfied": satisfied,
	}}, nil
}

// ReplayRunInput is the typed input for replaying a run.
type ReplayRunInput struct {
	RunID          string `path:"runID"`
	FromCheckpoint string `query:"from_checkpoint"`
	Version        string `query:"version"`
}

// ReplayRunOutput is the typed output for replaying a run.
type ReplayRunOutput struct {
	Body *domain.JobRun
}

func (s *Server) handleReplayRun(ctx context.Context, input *ReplayRunInput) (*ReplayRunOutput, error) {
	originalRun, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if !originalRun.Status.IsTerminal() {
		return nil, invalidRunState(originalRun.Status, runOperationReplay)
	}

	version, err := parseReplayVersion(input.Version)
	if err != nil {
		return nil, err
	}
	replayRun, err := s.newReplayRun(ctx, originalRun, replayRequest{version: version, route: "POST /v1/runs/{runID}/replay"})
	if err != nil {
		return nil, err
	}

	// Checkpoint-based replay: restore from a specific checkpoint sequence
	if input.FromCheckpoint != "" {
		seq, parseErr := strconv.Atoi(input.FromCheckpoint)
		if parseErr != nil || seq <= 0 {
			return nil, huma.Error400BadRequest("from_checkpoint must be a positive integer")
		}
		checkpoints, listErr := s.store.ListRunCheckpoints(ctx, input.RunID, 1000, nil)
		if listErr != nil {
			return nil, huma.Error500InternalServerError("failed to list checkpoints")
		}
		var found bool
		for _, cp := range checkpoints {
			if cp.Sequence == seq {
				replayRun.Payload = cp.State
				found = true
				break
			}
		}
		if !found {
			return nil, huma.Error404NotFound("checkpoint not found")
		}
		replayRun.DebugMode = true
	}

	if err := s.queue.Enqueue(ctx, replayRun); err != nil {
		return nil, replayError(err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunReplayed, "run", replayRun.ID, map[string]any{
		"original_run_id": input.RunID,
		"job_id":          originalRun.JobID,
		"from_checkpoint": input.FromCheckpoint,
		"debug_mode":      replayRun.DebugMode,
	})

	return &ReplayRunOutput{Body: replayRun}, nil
}

// ListDeadLetterRunsInput is the typed input for listing dead letter runs.
type ListDeadLetterRunsInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

// ListDeadLetterRunsOutput is the typed output for listing dead letter runs.
type ListDeadLetterRunsOutput struct {
	Body RunListResponse
}

func (s *Server) handleListDeadLetterRuns(ctx context.Context, input *ListDeadLetterRunsInput) (*ListDeadLetterRunsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}

	var runs []domain.JobRun
	if environmentIDFromContext(ctx) != "" {
		runs, err = s.listDeadLetterRunsForEnvironment(ctx, scope, limit+1, cursor)
	} else {
		runs, err = s.store.ListDeadLetterRunsScoped(ctx, scope, limit+1, cursor)
	}
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list dead letter runs")
	}

	return &ListDeadLetterRunsOutput{Body: runListPage(runs, limit)}, nil
}

// ReplayDeadLetterRunInput is the typed input for replaying a dead letter run.
type ReplayDeadLetterRunInput struct {
	RunID   string `path:"runID"`
	Version string `query:"version"`
}

// ReplayDeadLetterRunOutput is the typed output for replaying a dead letter run.
type ReplayDeadLetterRunOutput struct {
	Body *domain.JobRun
}

func (s *Server) handleReplayDeadLetterRun(ctx context.Context, input *ReplayDeadLetterRunInput) (*ReplayDeadLetterRunOutput, error) {
	original, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if !original.Status.IsDeadLetter() {
		return nil, invalidRunState(original.Status, runOperationReplay)
	}
	version, err := parseReplayVersion(input.Version)
	if err != nil {
		return nil, err
	}
	replayRun, err := s.newReplayRun(ctx, original, replayRequest{version: version, route: "POST /v1/runs/{runID}/dlq-replay"})
	if err != nil {
		return nil, err
	}
	if err := s.replayDeadLetter(ctx, original, replayRun, nil); err != nil {
		return nil, replayError(err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunReplayedDeadletter, "run", replayRun.ID, map[string]any{
		"original_run_id": input.RunID,
		"job_id":          original.JobID,
	})

	return &ReplayDeadLetterRunOutput{Body: replayRun}, nil
}

// BulkReplayDeadLetterRunsRequest is the request body for bulk replaying dead letter runs.
type BulkReplayDeadLetterRunsRequest struct {
	RunIDs    []string `json:"run_ids"`
	ProjectID string   `json:"project_id"`
	Limit     int      `json:"limit"`
}

// BulkReplayDeadLetterRunsInput is the typed input for bulk replaying dead letter runs.
type BulkReplayDeadLetterRunsInput struct {
	Body BulkReplayDeadLetterRunsRequest
}

// BulkReplayDeadLetterRunsOutput is the typed output for bulk replaying dead letter runs.
type BulkReplayDeadLetterRunsOutput struct {
	Body map[string]any
}

func (s *Server) handleBulkReplayDeadLetterRuns(ctx context.Context, input *BulkReplayDeadLetterRunsInput) (*BulkReplayDeadLetterRunsOutput, error) {
	req := input.Body

	hasRunIDs := len(req.RunIDs) > 0
	hasProjectID := req.ProjectID != ""
	if hasRunIDs == hasProjectID {
		return nil, &typedAPIError{
			status: http.StatusUnprocessableEntity,
			apiError: APIError{
				Code:    ErrorCodeValidationFailed,
				Message: "provide either run_ids or project_id",
			},
		}
	}

	// Enforce tenant isolation: if project_id is supplied, it must match the caller's project.
	if hasProjectID {
		if err := requireProjectMatch(ctx, req.ProjectID); err != nil {
			return nil, huma.Error403Forbidden("project access denied")
		}
	}

	// Enforce tenant isolation: if run_ids are supplied, verify each belongs to the caller's project.
	if hasRunIDs {
		if len(req.RunIDs) > 500 {
			return nil, &typedAPIError{
				status: http.StatusUnprocessableEntity,
				apiError: APIError{
					Code:    ErrorCodeValidationFailed,
					Message: "too many run_ids (max 500)",
				},
			}
		}
		for _, runID := range req.RunIDs {
			if _, err := s.getRunForAccess(ctx, runID); err != nil {
				return nil, err
			}
		}
	} else {
		if req.Limit <= 0 {
			req.Limit = 100
		}
		if req.Limit > 500 {
			return nil, &typedAPIError{
				status: http.StatusUnprocessableEntity,
				apiError: APIError{
					Code:    ErrorCodeValidationFailed,
					Message: "limit must be <= 500",
				},
			}
		}
	}

	runIDs := req.RunIDs
	if !hasRunIDs {
		var err error
		runIDs, err = s.deadLetterRunIDs(ctx, req.ProjectID, req.Limit)
		if err != nil {
			return nil, huma.Error500InternalServerError("failed to bulk replay dead letter runs")
		}
	}

	// Each dead letter is replayed in its own transaction, so one that cannot be
	// does not undo the others.
	runs := make([]domain.JobRun, 0, len(runIDs))
	skipped := make([]string, 0)
	var firstErr error
	for _, runID := range runIDs {
		replayRun, err := s.bulkReplayDeadLetterRun(ctx, runID)
		if err != nil {
			skipped = append(skipped, runID)
			if firstErr == nil && !errors.Is(err, store.ErrRunConflict) {
				firstErr = err
			}
			continue
		}
		runs = append(runs, *replayRun)
	}
	if len(runs) == 0 {
		if firstErr != nil {
			return nil, replayError(firstErr)
		}
		return nil, &typedAPIError{
			status:   http.StatusConflict,
			apiError: APIError{Code: ErrorCodeConflict, Message: "no dead_letter runs available for replay"},
		}
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunBulkReplayedDeadletter, "run", "", map[string]any{
		"count":      len(runs),
		"project_id": projectIDFromContext(ctx),
		"run_ids":    req.RunIDs,
	})

	return &BulkReplayDeadLetterRunsOutput{Body: map[string]any{"replayed": runs, "count": len(runs), "skipped": skipped}}, nil
}

// deadLetterRunIDs picks up to limit runs of the project's dead letter queue,
// among those an environment-bound key may touch.
func (s *Server) deadLetterRunIDs(ctx context.Context, projectID string, limit int) ([]string, error) {
	if environmentIDFromContext(ctx) != "" {
		scope, err := requestProjectScope(projectIDFromContext(ctx))
		if err != nil {
			return nil, err
		}
		return s.deadLetterRunIDsForEnvironment(ctx, scope, limit)
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	return s.store.ListDeadLetterRunIDs(ctx, scope, limit)
}

func (s *Server) bulkReplayDeadLetterRun(ctx context.Context, runID string) (*domain.JobRun, error) {
	original, err := s.getRunForAccess(ctx, runID)
	if err != nil {
		return nil, err
	}
	if !original.Status.IsDeadLetter() {
		return nil, store.ErrRunConflict
	}
	replayRun, err := s.newReplayRun(ctx, original, replayRequest{route: "POST /v1/runs/bulk-dlq-replay"})
	if err != nil {
		return nil, err
	}
	if err := s.replayDeadLetter(ctx, original, replayRun, nil); err != nil {
		return nil, err
	}
	return replayRun, nil
}

// ListChildRunsInput is the typed input for listing child runs.
type ListChildRunsInput struct {
	RunID  string `path:"runID"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

// ListChildRunsOutput is the typed output for listing child runs.
type ListChildRunsOutput struct {
	Body RunListResponse
}

func (s *Server) handleListChildRuns(ctx context.Context, input *ListChildRunsInput) (*ListChildRunsOutput, error) {
	if err := s.requireRunAccess(ctx, input.RunID); err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	children, err := s.store.ListChildRuns(ctx, input.RunID, limit+1, cursor)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list children")
	}

	return &ListChildRunsOutput{Body: runListPage(children, limit)}, nil
}

// GetDebugBundleInput is the typed input for getting a debug bundle.
type GetDebugBundleInput struct {
	RunID string `path:"runID"`
}

// GetDebugBundleOutput is the typed output for getting a debug bundle.
type GetDebugBundleOutput struct {
	Body *domain.DebugBundle
}

func (s *Server) handleGetDebugBundle(ctx context.Context, input *GetDebugBundleInput) (*GetDebugBundleOutput, error) {
	if err := s.requireRunAccess(ctx, input.RunID); err != nil {
		return nil, err
	}

	bundle, err := s.store.GetDebugBundle(ctx, input.RunID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, huma.Error500InternalServerError("failed to get debug bundle")
	}

	return &GetDebugBundleOutput{Body: bundle}, nil
}

// SetDebugModeRequest is the request body for setting debug mode.
type SetDebugModeRequest struct {
	DebugMode bool `json:"debug_mode"`
}

// SetDebugModeInput is the typed input for setting debug mode.
type SetDebugModeInput struct {
	RunID string `path:"runID"`
	Body  SetDebugModeRequest
}

// SetDebugModeOutput is the typed output for setting debug mode.
type SetDebugModeOutput struct {
	Body map[string]string
}

func (s *Server) handleSetDebugMode(ctx context.Context, input *SetDebugModeInput) (*SetDebugModeOutput, error) {
	run, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.store.UpdateRunDebugMode(ctx, scope, input.RunID, input.Body.DebugMode); err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, huma.Error500InternalServerError("failed to update debug mode")
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunDebugModeSet, "run", input.RunID, map[string]any{
		"enabled": input.Body.DebugMode,
	})

	return &SetDebugModeOutput{Body: map[string]string{"status": "ok"}}, nil
}

// ListRunLineageInput is the typed input for listing run lineage.
type ListRunLineageInput struct {
	RunID  string `path:"runID"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

// ListRunLineageOutput is the typed output for listing run lineage.
type ListRunLineageOutput struct {
	Body RunListResponse
}

func (s *Server) handleListRunLineage(ctx context.Context, input *ListRunLineageInput) (*ListRunLineageOutput, error) {
	if err := s.requireRunAccess(ctx, input.RunID); err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	runs, err := s.store.ListRunLineage(ctx, input.RunID, limit+1, cursor)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to list run lineage")
	}

	return &ListRunLineageOutput{Body: runListPage(runs, limit)}, nil
}

// ResetIdempotencyKeyInput is the typed input for resetting a run's idempotency key.
type ResetIdempotencyKeyInput struct {
	RunID string `path:"runID"`
}

// ResetIdempotencyKeyOutput is the typed output for resetting a run's idempotency key.
type ResetIdempotencyKeyOutput struct {
	Body map[string]string
}

func (s *Server) handleResetIdempotencyKey(ctx context.Context, input *ResetIdempotencyKeyInput) (*ResetIdempotencyKeyOutput, error) {
	run, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.store.ResetRunIdempotencyKey(ctx, scope, input.RunID); err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found or not eligible for idempotency reset")
		}
		return nil, huma.Error500InternalServerError("failed to reset idempotency key")
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunIdempotencyKeyReset, "run", input.RunID, nil)

	return &ResetIdempotencyKeyOutput{Body: map[string]string{"status": "reset", "run_id": input.RunID}}, nil
}

// RescheduleRunRequest is the request body for rescheduling a run.
type RescheduleRunRequest struct {
	ScheduledAt time.Time       `json:"scheduled_at" validate:"required"`
	Payload     json.RawMessage `json:"payload,omitempty"`
}

// RescheduleRunInput is the typed input for rescheduling a run.
type RescheduleRunInput struct {
	RunID string `path:"runID"`
	Body  RescheduleRunRequest
}

// RescheduleRunOutput is the typed output for rescheduling a run.
type RescheduleRunOutput struct {
	Body *domain.JobRun
}

func (s *Server) handleRescheduleRun(ctx context.Context, input *RescheduleRunInput) (*RescheduleRunOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}
	if err := validatePayloadSize(req.Payload); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	run, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.store.RescheduleRun(ctx, scope, input.RunID, req.ScheduledAt, req.Payload); err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found or not eligible for rescheduling")
		}
		return nil, huma.Error500InternalServerError("failed to reschedule run")
	}

	updatedRun, err := s.tenantRun(ctx, input.RunID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to fetch rescheduled run")
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunRescheduled, "run", input.RunID, map[string]any{
		"job_id":           run.JobID,
		"new_scheduled_at": req.ScheduledAt,
		"payload_changed":  len(req.Payload) > 0,
	})

	return &RescheduleRunOutput{Body: updatedRun}, nil
}

// BulkReplayRunsRequest is the request body for bulk replaying runs.
type BulkReplayRunsRequest struct {
	RunIDs []string `json:"run_ids" validate:"required,min=1,max=100"`
}

// BulkReplayRunsInput is the typed input for bulk replaying runs.
type BulkReplayRunsInput struct {
	Body BulkReplayRunsRequest
}

// BulkReplayRunsOutput is the typed output for bulk replaying runs.
type BulkReplayRunsOutput struct {
	Body map[string]any
}

func (s *Server) handleBulkReplayRuns(ctx context.Context, input *BulkReplayRunsInput) (*BulkReplayRunsOutput, error) {
	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}

	type replayResult struct {
		OriginalRunID string `json:"original_run_id"`
		NewRunID      string `json:"new_run_id,omitempty"`
		Status        string `json:"status"`
		Error         string `json:"error,omitempty"`
	}

	results := make([]replayResult, 0, len(req.RunIDs))
	replayed := 0

	for _, runID := range req.RunIDs {
		original, err := s.getRunForAccess(ctx, runID)
		if err != nil {
			results = append(results, replayResult{OriginalRunID: runID, Status: "failed", Error: "run not found"})
			continue
		}
		if !original.Status.IsTerminal() {
			results = append(results, replayResult{OriginalRunID: runID, Status: "skipped", Error: "run is not replayable"})
			continue
		}

		replayRun, err := s.newReplayRun(ctx, original, replayRequest{route: "POST /v1/runs/bulk-replay"})
		if err != nil {
			results = append(results, replayResult{OriginalRunID: runID, Status: "failed", Error: replayItemError(err)})
			continue
		}
		if err := s.queue.Enqueue(ctx, replayRun); err != nil {
			results = append(results, replayResult{OriginalRunID: runID, Status: "failed", Error: "enqueue failed"})
			continue
		}

		results = append(results, replayResult{OriginalRunID: runID, NewRunID: replayRun.ID, Status: "replayed"})
		replayed++
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunBulkReplayed, "run", "", map[string]any{
		"count":   replayed,
		"total":   len(req.RunIDs),
		"run_ids": req.RunIDs,
	})

	return &BulkReplayRunsOutput{Body: map[string]any{"results": results, "total": len(req.RunIDs), "replayed": replayed}}, nil
}

// PauseRunInput is the typed input for pausing a run.
type PauseRunInput struct {
	RunID string `path:"runID"`
}

// PauseRunOutput is the typed output for pausing a run.
type PauseRunOutput struct {
	Body *domain.JobRun
}

func (s *Server) handlePauseRun(ctx context.Context, input *PauseRunInput) (*PauseRunOutput, error) {
	run, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	if run.Status == domain.RunStatePaused {
		return &PauseRunOutput{Body: run}, nil
	}
	if run.Status != domain.RunStateRunning {
		return nil, invalidRunState(run.Status, runOperationPause)
	}

	if err := s.moveRunForRequest(ctx, run, domain.RunStateRunning, domain.RunStatePaused, map[string]any{
		"metadata": map[string]string{},
	}); err != nil {
		return nil, huma.Error409Conflict("failed to pause run")
	}

	updatedRun, err := s.tenantRun(ctx, run.ID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get updated run")
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunPaused, "run", run.ID, map[string]any{
		"job_id": run.JobID,
	})

	return &PauseRunOutput{Body: updatedRun}, nil
}

// ResumeRunInput is the typed input for resuming a run.
type ResumeRunInput struct {
	RunID string `path:"runID"`
}

// ResumeRunOutput is the typed output for resuming a run.
type ResumeRunOutput struct {
	Body *domain.JobRun
}

func (s *Server) handleResumeRun(ctx context.Context, input *ResumeRunInput) (*ResumeRunOutput, error) {
	run, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	if run.Status != domain.RunStatePaused {
		return nil, invalidRunState(run.Status, runOperationResume)
	}

	if err := s.moveRunForRequest(ctx, run, domain.RunStatePaused, domain.RunStateQueued, map[string]any{
		"started_at":  nil,
		"finished_at": nil,
		"metadata":    map[string]string{},
	}); err != nil {
		return nil, huma.Error409Conflict("failed to resume run")
	}

	updatedRun, err := s.tenantRun(ctx, run.ID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get updated run")
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunResumed, "run", run.ID, map[string]any{
		"job_id": run.JobID,
	})

	return &ResumeRunOutput{Body: updatedRun}, nil
}

// RestartRunInput is the typed input for restarting a run.
type RestartRunInput struct {
	RunID string `path:"runID"`
	Body  restartRunRequest
}

// RestartRunOutput is the typed output for restarting a run.
type RestartRunOutput struct {
	Body *domain.JobRun
}

type restartRunRequest struct{}

func (s *Server) handleRestartRun(ctx context.Context, input *RestartRunInput) (*RestartRunOutput, error) {
	run, err := s.getRunForAccess(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	if !isRestartableRunStatus(run.Status) {
		return nil, huma.Error400BadRequest("run must be running or paused to restart")
	}

	if err := s.moveRunForRequest(ctx, run, run.Status, domain.RunStateQueued, map[string]any{
		"started_at":  nil,
		"finished_at": nil,
		"metadata":    map[string]string{},
	}); err != nil {
		return nil, huma.Error409Conflict("failed to restart run")
	}

	updatedRun, err := s.tenantRun(ctx, run.ID)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to get updated run")
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunRestarted, "run", run.ID, map[string]any{
		"job_id": run.JobID,
	})

	return &RestartRunOutput{Body: updatedRun}, nil
}

func isRestartableRunStatus(status domain.RunStateName) bool {
	switch status {
	case domain.RunStateRunning, domain.RunStatePaused:
		return true
	default:
		return false
	}
}

// parseBracketParam extracts the key from bracket notation params like "metadata[key]".
// Returns the inner key and true if the param matches "prefix[key]".
func parseBracketParam(param, prefix string) (string, bool) {
	if !strings.HasPrefix(param, prefix+"[") || !strings.HasSuffix(param, "]") {
		return "", false
	}
	key := param[len(prefix)+1 : len(param)-1]
	if key == "" {
		return "", false
	}
	return key, true
}

func (s *Server) listRunsWithFilters(
	ctx context.Context,
	scope store.ProjectScope,
	statusQuery *domain.RunStateName,
	statuses map[domain.RunStateName]struct{},
	tagKey, tagValue string,
	metadataKey, metadataValue, triggeredBy, batchID, jobID *string,
	payloadContains json.RawMessage,
	executionMode *domain.ExecutionMode,
	failureReason *domain.FailureReason,
	limit int,
	cursor *domain.PageCursor,
) ([]domain.JobRun, error) {
	if lister, ok := s.store.(interface {
		ListRunsByProjectFilteredScoped(context.Context, store.TenantScope, *domain.RunStateName, []domain.RunStateName, string, string, *string, *string, *string, *string, *string, json.RawMessage, *domain.ExecutionMode, *domain.FailureReason, int, *domain.PageCursor) ([]domain.JobRun, error)
	}); ok {
		statusList := make([]domain.RunStateName, 0, len(statuses))
		for status := range statuses {
			statusList = append(statusList, status)
		}
		tenant, err := requestScopeIn(ctx, scope.ProjectID())
		if err != nil {
			return nil, err
		}
		return lister.ListRunsByProjectFilteredScoped(
			ctx,
			tenant,
			statusQuery,
			statusList,
			tagKey,
			tagValue,
			metadataKey,
			metadataValue,
			triggeredBy,
			batchID,
			jobID,
			payloadContains,
			executionMode,
			failureReason,
			limit,
			cursor,
		)
	}

	jobEnvCache := make(map[string]bool)
	filtered := make([]domain.JobRun, 0, limit)
	pageCursor := cursor
	fetchLimit := max(limit, 25)

	for {
		var (
			page []domain.JobRun
			err  error
		)
		page, err = s.store.ListRunsByProjectScoped(
			ctx,
			scope,
			statusQuery,
			metadataKey,
			metadataValue,
			triggeredBy,
			batchID,
			jobID,
			payloadContains,
			executionMode,
			failureReason,
			fetchLimit,
			pageCursor,
		)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return filtered, nil
		}

		for _, run := range page {
			if !runMatchesTagFilter(run, tagKey, tagValue) || !runMatchesStatusFilter(run, statuses) {
				continue
			}
			if environmentIDFromContext(ctx) != "" {
				allowed, err := s.runMatchesEnvironment(ctx, run, jobEnvCache)
				if err != nil {
					return nil, err
				}
				if !allowed {
					continue
				}
			}
			filtered = append(filtered, run)
			if len(filtered) >= limit {
				return filtered, nil
			}
		}

		if len(page) < fetchLimit {
			return filtered, nil
		}
		last := page[len(page)-1]
		pageCursor = new(domain.NewPageCursor(last.CreatedAt, last.ID))
	}
}

func runMatchesStatusFilter(run domain.JobRun, statuses map[domain.RunStateName]struct{}) bool {
	if len(statuses) == 0 {
		return true
	}
	_, ok := statuses[run.Status]
	return ok
}

func runMatchesTagFilter(run domain.JobRun, tagKey, tagValue string) bool {
	if tagKey == "" {
		return true
	}
	if len(run.Tags) == 0 {
		return false
	}
	value, ok := run.Tags[tagKey]
	if !ok {
		return false
	}
	if tagValue == "" {
		return true
	}
	return value == tagValue
}
