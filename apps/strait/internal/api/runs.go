package api

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/debug"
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
	run, err := s.ownedRun(ctx, input.RunID)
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
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}

	runs, err := s.runStore().ListRunsByProjectScoped(ctx, scope, query.storeFilter())
	if err != nil {
		return nil, internalError("failed to list runs", err)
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
	return s.runStore().UpdateRunStatusScoped(ctx, scope, run.ID, from, to, fields)
}

// runMoveError answers a move of a run that was refused. Only a run that is in another state is a conflict: a
// caller does not send a conflict again, and a database that failed says nothing about the run.
func runMoveError(err error, failed string) error {
	if errors.Is(err, store.ErrRunConflict) {
		return huma.Error409Conflict(failed)
	}
	if _, ok := errors.AsType[*domain.InvalidTransitionError](err); ok {
		return huma.Error409Conflict(failed)
	}
	if _, ok := errors.AsType[huma.StatusError](err); ok {
		return err
	}
	return lookupError(err, store.ErrRunNotFound, "run not found", failed)
}

// CancelRunRequest is the optional body of a cancel. A body, not a query
// parameter, so the free text stays out of request logs.
type CancelRunRequest struct {
	Reason string `json:"reason,omitempty" maxLength:"500" doc:"Why the run is canceled. Stored as the run's error; \"canceled by user\" when absent."`
}

// CancelRunInput is the typed input for canceling a run.
type CancelRunInput struct {
	RunID string `path:"runID"`
	// A pointer so the schema marks the body optional.
	Body *CancelRunRequest
}

// CancelRunOutput is the typed output for canceling a run.
type CancelRunOutput struct {
	Body *domain.JobRun
}

// cancelMoveAttempts bounds how often a cancel re-reads a run that moved
// between the read and the move, for example a queued run a worker claims.
const cancelMoveAttempts = 3

// maxCancelReasonLen is counted in characters, as the maxLength of the schema is.
const maxCancelReasonLen = 500

const defaultCancelReason = "canceled by user"

//nolint:gocognit,gocyclo,maintidx,cyclop // Access checks and the finalization of a canceled run stay together.
func (s *Server) handleCancelRun(ctx context.Context, input *CancelRunInput) (*CancelRunOutput, error) {
	var given string
	if input.Body != nil {
		given = input.Body.Reason
	}
	if utf8.RuneCountInString(given) > maxCancelReasonLen {
		return nil, huma.Error400BadRequest(fmt.Sprintf("reason must be %d characters or fewer", maxCancelReasonLen))
	}
	reason := cmp.Or(strings.TrimSpace(given), defaultCancelReason)

	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if err := s.refuseWorkflowRun(ctx, run, runOperationCancel); err != nil {
		return nil, err
	}

	if run.Status.IsFinal() {
		return s.cancelOfFinalRun(ctx, run)
	}

	var canceledCount int64
	for attempt := 1; ; attempt++ {
		count, err := s.cancelRunForRequest(ctx, run, time.Now(), reason)
		if err == nil {
			canceledCount = count
			break
		}
		if !errors.Is(err, store.ErrRunConflict) {
			return nil, runMoveError(err, "failed to cancel run")
		}
		// The run may have finished, been canceled, or moved on, for example
		// a queued run a worker claimed, since it was read.
		current, getErr := s.tenantRun(ctx, run.ID)
		if getErr != nil {
			return nil, runMoveError(getErr, "failed to cancel run")
		}
		if current.Status.IsFinal() {
			return s.cancelOfFinalRun(ctx, current)
		}
		if current.Status == run.Status || attempt >= cancelMoveAttempts {
			return nil, huma.Error409Conflict("failed to cancel run")
		}
		run = current
	}

	// A callback that cancels runs has moved the step of this one in the same transaction.
	if _, done := s.pipelineCallback.(jobRunCanceler); !done && s.pipelineCallback != nil {
		canceledRun := *run
		canceledRun.Status = domain.RunStateCanceled
		canceledRun.Error = reason
		if cbErr := s.pipelineCallback.OnJobRunTerminal(ctx, &canceledRun); cbErr != nil {
			slog.Error("pipeline callback failed", fieldError, cbErr)
		}
	}

	s.recordChildCancellations(ctx, canceledCount)

	updatedRun, err := s.tenantRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunCancelled, "run", run.ID, map[string]any{
		fieldJobID:            run.JobID,
		fieldPreviousStatus:   string(run.Status),
		fieldChildrenCanceled: canceledCount,
		fieldReason:           reason,
	})

	return &CancelRunOutput{Body: updatedRun}, nil
}

// cancelOfFinalRun answers a cancel of a finished run. Canceling a canceled run
// again returns it unchanged, and cancels what is still unfinished below it.
func (s *Server) cancelOfFinalRun(ctx context.Context, run *domain.JobRun) (*CancelRunOutput, error) {
	if run.Status == domain.RunStateCanceled {
		if err := s.cancelUnfinishedBelow(ctx, run); err != nil {
			return nil, err
		}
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
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	deps, err := s.listCachedJobDependencies(ctx, scope, run.JobID, 1000)
	if err != nil {
		return nil, internalError("failed to list job dependencies", err)
	}

	satisfied, err := s.jobDependencyStore().AreJobDependenciesSatisfied(ctx, run)
	if err != nil {
		return nil, internalError("failed to evaluate dependencies", err)
	}

	return &GetRunDependencyStatusOutput{Body: map[string]any{
		fieldRunID:               run.ID,
		fieldJobID:               run.JobID,
		fieldStatus:              string(run.Status),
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
	originalRun, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if err := s.refuseWorkflowRun(ctx, originalRun, runOperationReplay); err != nil {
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
		state, err := s.checkpointState(ctx, originalRun, input.FromCheckpoint)
		if err != nil {
			return nil, err
		}
		replayRun.Payload, replayRun.PayloadRef = state, nil
		replayRun.DebugMode = true
	}

	if err := s.queue.Enqueue(ctx, replayRun); err != nil {
		return nil, replayError(err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunReplayed, "run", replayRun.ID, map[string]any{
		fieldOriginalRunID: input.RunID,
		fieldJobID:         originalRun.JobID,
		"from_checkpoint":  input.FromCheckpoint,
		"debug_mode":       replayRun.DebugMode,
	})

	return &ReplayRunOutput{Body: replayRun}, nil
}

// checkpointState returns what the run saved at the checkpoint with this sequence number.
func (s *Server) checkpointState(ctx context.Context, run *domain.JobRun, sequence string) (json.RawMessage, error) {
	seq, err := strconv.Atoi(sequence)
	if err != nil || seq <= 0 {
		return nil, huma.Error400BadRequest("from_checkpoint must be a positive integer")
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	checkpoint, err := s.runDataStore().GetRunCheckpointBySequence(ctx, scope, run.ID, seq)
	if err != nil {
		return nil, lookupError(err, store.ErrCheckpointNotFound, "checkpoint not found", "failed to read checkpoint")
	}
	return checkpoint.State, nil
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

	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}

	masked, err := s.maskedFilterFor(ctx, nil)
	if err != nil {
		return nil, err
	}

	var runs []domain.JobRun
	if masked == nil {
		runs, err = s.deadLetterStore().ListDeadLetterRunsScoped(ctx, scope, limit+1, cursor)
	} else {
		runs, err = s.deadLetterStore().ListDeadLetterRunsFilteredScoped(ctx, scope, nil, masked, limit+1, cursor)
	}
	if err != nil {
		return nil, internalError("failed to list dead letter runs", err)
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
	original, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if err := s.refuseWorkflowRun(ctx, original, runOperationReplay); err != nil {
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
		fieldOriginalRunID: input.RunID,
		fieldJobID:         original.JobID,
	})

	return &ReplayDeadLetterRunOutput{Body: replayRun}, nil
}

// BulkReplayDeadLetterRunsRequest is the request body for bulk replaying dead letter runs.
type BulkReplayDeadLetterRunsRequest struct {
	RunIDs    []string `json:"run_ids" doc:"Runs to replay, at most 500, in place of project_id. Each is a run's UUID or its public id, such as run_01h455vb4pex5vsknk084sn02q."`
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

// maxBulkRuns is the most runs one bulk request names or changes.
const maxBulkRuns = 500

//nolint:gocognit,nestif,gocyclo,maintidx,cyclop // Tenant checks of every run precede the durable replay in one place.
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
	var named []string
	if hasRunIDs {
		if len(req.RunIDs) > maxBulkRuns {
			return nil, &typedAPIError{
				status: http.StatusUnprocessableEntity,
				apiError: APIError{
					Code:    ErrorCodeValidationFailed,
					Message: "too many run_ids (max 500)",
				},
			}
		}
		var err error
		if named, err = s.readRunIDList(req.RunIDs); err != nil {
			return nil, err
		}
		for _, runID := range named {
			if _, err := s.ownedRun(ctx, runID); err != nil {
				return nil, err
			}
		}
	} else {
		if req.Limit <= 0 {
			req.Limit = 100
		}
		if req.Limit > maxBulkRuns {
			return nil, &typedAPIError{
				status: http.StatusUnprocessableEntity,
				apiError: APIError{
					Code:    ErrorCodeValidationFailed,
					Message: "limit must be <= maxBulkRuns",
				},
			}
		}
	}

	runIDs, sent := named, req.RunIDs
	if !hasRunIDs {
		var err error
		runIDs, err = s.deadLetterRunIDs(ctx, req.ProjectID, req.Limit)
		if err != nil {
			return nil, internalError("failed to bulk replay dead letter runs", err)
		}
		sent = runIDs
	}

	if err := s.lockDeadLetterRuns(ctx, runIDs); err != nil {
		return nil, internalError("failed to bulk replay dead letter runs", err)
	}
	replays := make([]*domain.JobRun, len(runIDs))
	failures := make([]*itemFailure, len(runIDs))
	for _, i := range orderOfIDs(runIDs) {
		failures[i] = s.runItem(ctx, "bulk replay dead letter run", func(itemCtx context.Context) error {
			var err error
			replays[i], err = s.bulkReplayDeadLetterRun(itemCtx, runIDs[i])
			return err
		}, fieldRunID, runIDs[i]) //nolint:nilaway // i indexes runIDs
	}

	runs := make([]domain.JobRun, 0, len(runIDs))
	skipped := make([]string, 0)
	runIDsByProject := make(map[string][]string)
	var firstErr error
	for i, failure := range failures {
		if failure == nil {
			runs = append(runs, *replays[i])
			projectID := replays[i].ProjectID
			if projectID == "" {
				projectID = req.ProjectID
			}
			if projectID != "" {
				runIDsByProject[projectID] = append(runIDsByProject[projectID], runIDs[i])
			}
			continue
		}
		skipped = append(skipped, sent[i])
		if firstErr == nil && !errors.Is(failure.err, errRunNotReplayable) {
			firstErr = failure.err
		}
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

	for _, projectID := range slices.Sorted(maps.Keys(runIDsByProject)) {
		projectRunIDs := runIDsByProject[projectID]
		s.emitAuditEvent(auditContextWithProject(ctx, projectID), domain.AuditActionRunBulkReplayedDeadletter, "run", "", map[string]any{
			fieldCount:     len(projectRunIDs),
			fieldProjectID: projectID,
			fieldRunIDs:    projectRunIDs,
		})
	}
	if len(runIDsByProject) == 0 {
		s.emitAuditEvent(ctx, domain.AuditActionRunBulkReplayedDeadletter, "run", "", map[string]any{
			fieldCount:     len(runs),
			fieldProjectID: projectIDFromContext(ctx),
			fieldRunIDs:    named,
		})
	}

	return &BulkReplayDeadLetterRunsOutput{Body: map[string]any{fieldReplayed: runs, fieldCount: len(runs), wordSkipped: skipped}}, nil
}

// lockDeadLetterRuns locks the runs of a bulk replay before the first is
// replayed. Without a request transaction each replay commits on its own and
// nothing is locked here.
func (s *Server) lockDeadLetterRuns(ctx context.Context, runIDs []string) error {
	if _, held := store.TxFromContext(ctx); !held {
		return nil
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return err
	}
	return s.deadLetterStore().LockDeadLetterRuns(ctx, scope, runIDs)
}

// orderOfIDs is the indexes of ids in the order of the ids, an id named twice in
// the order of the request.
func orderOfIDs(ids []string) []int {
	order := make([]int, len(ids))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return strings.Compare(ids[a], ids[b]) })
	return order
}

// deadLetterRunIDs picks up to limit runs of the project's dead letter queue,
// among those an environment-bound key may touch.
func (s *Server) deadLetterRunIDs(ctx context.Context, projectID string, limit int) ([]string, error) {
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	return s.deadLetterStore().ListDeadLetterRunIDs(ctx, scope, limit)
}

func (s *Server) bulkReplayDeadLetterRun(ctx context.Context, runID string) (*domain.JobRun, error) {
	original, err := s.ownedRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	if err := s.refuseWorkflowRun(ctx, original, runOperationReplay); err != nil {
		return nil, err
	}
	if !original.Status.IsDeadLetter() {
		return nil, errRunNotReplayable
	}
	replayRun, err := s.newReplayRun(ctx, original, replayRequest{route: "POST /v1/runs/bulk-dlq-replay"})
	if err != nil {
		return nil, err
	}
	if err := s.replayDeadLetter(ctx, original, replayRun, nil); err != nil {
		if errors.Is(err, store.ErrRunConflict) && !errors.Is(err, store.ErrRunAlreadyReplayed) {
			return nil, errRunNotReplayable
		}
		return nil, replayError(err)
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
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}

	children, err := s.runStore().ListChildRunsScoped(ctx, scope, input.RunID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list children", err)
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

	bundle, err := s.runStore().GetDebugBundle(ctx, input.RunID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to get debug bundle", err)
	}
	if bundle, err = s.redactDebugBundle(ctx, bundle); err != nil {
		return nil, err
	}

	return &GetDebugBundleOutput{Body: bundle}, nil
}

// redactDebugBundle hides what a debug bundle may not show. A bundle that cannot be redacted, as
// when the key store does not open the project's secrets, is refused.
func (s *Server) redactDebugBundle(ctx context.Context, bundle *domain.DebugBundle) (*domain.DebugBundle, error) {
	if bundle == nil || bundle.Run == nil {
		return bundle, nil
	}
	scope, err := requestProjectScope(bundle.Run.ProjectID)
	if err != nil {
		return nil, err
	}
	redaction, err := s.runStore().GetProjectRedaction(ctx, scope)
	if err != nil {
		return nil, internalError("failed to redact debug bundle", err)
	}
	redactor, err := debug.NewRedactor(debug.Policy{
		Reader:       debug.ReaderProject,
		Key:          redaction.Key,
		HiddenFields: redaction.HiddenFields,
		Sealed:       redaction.Sealed,
	})
	if err != nil {
		return nil, internalError("failed to redact debug bundle", err)
	}
	redacted, err := debug.Redact(redactor, bundle)
	if err != nil {
		return nil, internalError("failed to redact debug bundle", err)
	}
	return redacted, nil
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
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.runStore().UpdateRunDebugMode(ctx, scope, input.RunID, input.Body.DebugMode); err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to update debug mode", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunDebugModeSet, "run", input.RunID, map[string]any{
		fieldEnabled: input.Body.DebugMode,
	})

	return &SetDebugModeOutput{Body: map[string]string{fieldStatus: "ok"}}, nil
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
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}

	runs, err := s.runStore().ListRunLineageScoped(ctx, scope, input.RunID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list run lineage", err)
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
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}

	if err := s.runStore().ResetRunIdempotencyKey(ctx, scope, input.RunID); err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found or not eligible for idempotency reset")
		}
		return nil, internalError("failed to reset idempotency key", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunIdempotencyKeyReset, "run", input.RunID, nil)

	return &ResetIdempotencyKeyOutput{Body: map[string]string{fieldStatus: "reset", fieldRunID: input.RunID}}, nil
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
	if err := validatePayloadSize(req.Payload); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if err := s.requireRunJobReach(ctx, run.JobID); err != nil {
		return nil, err
	}
	if err := s.refuseWorkflowRun(ctx, run, runOperationReschedule); err != nil {
		return nil, err
	}
	if err := validateTriggerScheduledAt(&req.ScheduledAt); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if err := s.checkReschedulePayload(ctx, run, req.Payload); err != nil {
		return nil, err
	}

	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.runStore().RescheduleRun(ctx, scope, input.RunID, req.ScheduledAt, req.Payload); err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found or not eligible for rescheduling")
		}
		return nil, internalError("failed to reschedule run", err)
	}

	updatedRun, err := s.tenantRun(ctx, input.RunID)
	if err != nil {
		return nil, internalError("failed to fetch rescheduled run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunRescheduled, "run", input.RunID, map[string]any{
		fieldJobID:         run.JobID,
		"new_scheduled_at": req.ScheduledAt,
		"payload_changed":  len(req.Payload) > 0,
	})

	return &RescheduleRunOutput{Body: updatedRun}, nil
}

// BulkReplayRunsRequest is the request body for bulk replaying runs.
type BulkReplayRunsRequest struct {
	RunIDs []string `json:"run_ids" validate:"required,min=1,max=100" doc:"Runs to replay, at most 100. Each is a run's UUID or its public id, such as run_01h455vb4pex5vsknk084sn02q."`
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
	runIDs, err := s.readRunIDList(req.RunIDs)
	if err != nil {
		return nil, err
	}

	type replayResult struct {
		OriginalRunID string `json:"original_run_id"`
		NewRunID      string `json:"new_run_id,omitempty"`
		Status        string `json:"status"`
		Error         string `json:"error,omitempty"`
	}

	results := make([]replayResult, 0, len(req.RunIDs))
	replayed := 0
	runIDsByProject := make(map[string][]string)

	for i, runID := range runIDs {
		sent := req.RunIDs[i]
		var replayRun *domain.JobRun
		failure := s.runItem(ctx, "bulk replay run", func(itemCtx context.Context) error {
			var err error
			replayRun, err = s.bulkReplayRun(itemCtx, runID)
			return err
		}, fieldRunID, runID)
		switch {
		case failure == nil:
			results = append(results, replayResult{OriginalRunID: sent, NewRunID: replayRun.ID, Status: fieldReplayed}) //nolint:nilaway // a nil failure means bulkReplayRun returned a run
			replayed++
			if replayRun.ProjectID != "" {
				runIDsByProject[replayRun.ProjectID] = append(runIDsByProject[replayRun.ProjectID], runID)
			}
		case errors.Is(failure.err, errRunNotReplayable):
			results = append(results, replayResult{OriginalRunID: sent, Status: wordSkipped, Error: failure.message})
		case errors.Is(failure.err, errReplayJobMissing), errors.Is(failure.err, errReplayJobDisabled):
			results = append(results, replayResult{OriginalRunID: sent, Status: wordFailed, Error: "job not found or disabled"})
		default:
			results = append(results, replayResult{OriginalRunID: sent, Status: wordFailed, Error: failure.message})
		}
	}

	s.recordBulkReplayAudit(ctx, domain.AuditActionRunBulkReplayed, "run", fieldRunIDs, runIDs, replayed, runIDsByProject)

	return &BulkReplayRunsOutput{Body: map[string]any{fieldResults: results, fieldTotal: len(req.RunIDs), fieldReplayed: replayed}}, nil
}

// recordBulkReplayAudit emits one bulk replay event for every project whose
// runs changed, with the fallback for a caller whose request changed none.
func (s *Server) recordBulkReplayAudit(
	ctx context.Context,
	action, resourceType, idsField string,
	requestedIDs []string,
	replayed int,
	idsByProject map[string][]string,
) {
	for _, projectID := range slices.Sorted(maps.Keys(idsByProject)) {
		projectIDs := idsByProject[projectID]
		s.emitAuditEvent(auditContextWithProject(ctx, projectID), action, resourceType, "", map[string]any{
			fieldCount: len(projectIDs),
			fieldTotal: len(projectIDs),
			idsField:   projectIDs,
		})
	}
	if len(idsByProject) == 0 && projectIDFromContext(ctx) != "" {
		s.emitAuditEvent(ctx, action, resourceType, "", map[string]any{
			fieldCount: replayed,
			fieldTotal: len(requestedIDs),
			idsField:   requestedIDs,
		})
	}
}

// bulkReplayRun creates the replay of one run of a bulk replay.
func (s *Server) bulkReplayRun(ctx context.Context, runID string) (*domain.JobRun, error) {
	original, err := s.ownedRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	if err := s.refuseWorkflowRun(ctx, original, runOperationReplay); err != nil {
		return nil, err
	}
	if !original.Status.IsTerminal() {
		return nil, errRunNotReplayable
	}
	replayRun, err := s.newReplayRun(ctx, original, replayRequest{route: "POST /v1/runs/bulk-replay"})
	if err != nil {
		return nil, err
	}
	if err := s.queue.Enqueue(ctx, replayRun); err != nil {
		return nil, replayError(err)
	}
	return replayRun, nil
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
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if err := s.refuseWorkflowRun(ctx, run, runOperationPause); err != nil {
		return nil, err
	}

	if run.Status == domain.RunStatePaused {
		return s.keepRunPaused(ctx, run)
	}
	if run.Status != domain.RunStateRunning {
		return nil, invalidRunState(run.Status, runOperationPause)
	}

	if err := s.moveRunForRequest(ctx, run, domain.RunStateRunning, domain.RunStatePaused, map[string]any{
		fieldMetadata: map[string]string{},
	}); err != nil {
		return nil, runMoveError(err, "failed to pause run")
	}

	updatedRun, err := s.tenantRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunPaused, "run", run.ID, map[string]any{
		fieldJobID: run.JobID,
	})

	return &PauseRunOutput{Body: updatedRun}, nil
}

// keepRunPaused answers the pause of a run that is paused already. One that a budget holds stays paused from now on
// until a person resumes it.
func (s *Server) keepRunPaused(ctx context.Context, run *domain.JobRun) (*PauseRunOutput, error) {
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}
	kept, err := s.runStore().KeepRunPaused(ctx, scope, run.ID)
	if err != nil {
		return nil, runMoveError(err, "failed to pause run")
	}
	if kept {
		s.emitAuditEvent(ctx, domain.AuditActionRunPaused, "run", run.ID, map[string]any{
			fieldJobID: run.JobID,
		})
	}
	return &PauseRunOutput{Body: run}, nil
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
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if err := s.refuseWorkflowRun(ctx, run, runOperationResume); err != nil {
		return nil, err
	}
	if err := s.requireRunJobReach(ctx, run.JobID); err != nil {
		return nil, err
	}

	if run.Status != domain.RunStatePaused {
		return nil, invalidRunState(run.Status, runOperationResume)
	}

	if err := s.moveRunForRequest(ctx, run, domain.RunStatePaused, domain.RunStateQueued, map[string]any{
		fieldStartedAt:  nil,
		fieldFinishedAt: nil,
		fieldMetadata:   map[string]string{},
	}); err != nil {
		return nil, runMoveError(err, "failed to resume run")
	}

	updatedRun, err := s.tenantRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunResumed, "run", run.ID, map[string]any{
		fieldJobID: run.JobID,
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
	run, err := s.ownedRun(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if err := s.requireRunJobReach(ctx, run.JobID); err != nil {
		return nil, err
	}
	if err := s.refuseWorkflowRun(ctx, run, runOperationRestart); err != nil {
		return nil, err
	}

	if !isRestartableRunStatus(run.Status) {
		return nil, huma.Error400BadRequest("run must be running or paused to restart")
	}

	if err := s.moveRunForRequest(ctx, run, run.Status, domain.RunStateQueued, map[string]any{
		fieldStartedAt:  nil,
		fieldFinishedAt: nil,
		fieldMetadata:   map[string]string{},
	}); err != nil {
		return nil, runMoveError(err, "failed to restart run")
	}

	updatedRun, err := s.tenantRun(ctx, run.ID)
	if err != nil {
		return nil, internalError("failed to get updated run", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunRestarted, "run", run.ID, map[string]any{
		fieldJobID: run.JobID,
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
