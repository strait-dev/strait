package rest

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/runs"
	"strait/internal/store"
)

// maxBulkRuns is the most runs one bulk request names.
const maxBulkRuns = 500

// BulkCancelRunsRequest names the runs to cancel, by id or by a filter.
type BulkCancelRunsRequest struct {
	RunIDs []string          `json:"run_ids,omitempty" maxItems:"500" doc:"The runs to cancel, of any kind, at most 500."`
	Filter *BulkCancelFilter `json:"filter,omitempty" doc:"In place of run_ids: cancels the runs of jobs that match and have not started, at most 10,000 in one call."`
	Reason string            `json:"reason,omitempty" maxLength:"500" doc:"Why the runs are canceled. Stored as the error of each run."`
}

// BulkCancelFilter matches runs of jobs that have not started. A run has to match every field that is set.
type BulkCancelFilter struct {
	JobID       string              `json:"job_id,omitempty" doc:"A key of one environment has to name a job."`
	BatchID     string              `json:"bulk_operation_id,omitempty" doc:"The bulk trigger that made the runs."`
	TriggeredBy string              `json:"triggered_by,omitempty"`
	Status      domain.RunStateName `json:"status,omitempty"`
}

// BulkCancelResult is what the cancel did to one run.
type BulkCancelResult struct {
	RunID  string              `json:"run_id" doc:"The id as it was sent."`
	Status string              `json:"status" enum:"canceled,skipped,failed" doc:"skipped is a run that had ended already."`
	Kind   domain.RunKind      `json:"kind,omitempty"`
	Error  *BulkItemError      `json:"error,omitempty"`
	From   domain.RunStateName `json:"previous_status,omitempty"`
}

// BulkCancelResponse is the result of each run of a bulk cancel.
type BulkCancelResponse struct {
	Results  []BulkCancelResult `json:"results"`
	Total    int                `json:"total"`
	Canceled int                `json:"canceled"`
	Skipped  int                `json:"skipped" doc:"Runs that had already ended."`
	Failed   int                `json:"failed"`
	HasMore  bool               `json:"has_more" doc:"The filter matched more runs than one call cancels: send it again until this is false."`
}

type BulkCancelRunsInput struct {
	Body BulkCancelRunsRequest
}

type BulkCancelRunsOutput struct {
	Body BulkCancelResponse
}

//nolint:cyclop,maintidx // The checks of the request and the result of each run read as one list.
func (s *Server) handleBulkCancelRuns(ctx context.Context, input *BulkCancelRunsInput) (*BulkCancelRunsOutput, error) {
	if s.runControls == nil {
		return nil, errRunControlsMissing
	}
	req := input.Body
	if (len(req.RunIDs) > 0) == (req.Filter != nil) {
		return nil, invalidBody("send either run_ids or filter")
	}
	if req.Filter != nil {
		return s.cancelByFilter(ctx, *req.Filter, req.Reason)
	}
	ids, err := bulkRunIDs(req.RunIDs)
	if err != nil {
		return nil, err
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	canceled, err := s.runControls.CancelAll(ctx, scope, ids, runs.Request{Reason: req.Reason, CreatedBy: actorFromContext(ctx)})
	if err != nil {
		return nil, s.runOperationError(ctx, err, "failed to cancel runs")
	}
	answer := BulkCancelResponse{Results: make([]BulkCancelResult, 0, len(canceled)), Total: len(canceled)}
	changed := make(map[domain.RunKind][]string)
	seen := make(map[string]bool, len(canceled))
	for i, item := range canceled {
		result := BulkCancelResult{RunID: req.RunIDs[i], Kind: item.Kind, From: item.From}
		failure := s.bulkItemFailure(ctx, "bulk cancel run", item.Err, item.RunID)
		switch {
		case failure == nil && item.Changed && !seen[ids[i]]:
			result.Status = wordCanceled
			answer.Canceled++
			changed[item.Kind] = append(changed[item.Kind], item.RunID)
		case failure == nil, failure.Code == ErrorCodeInvalidRunStatus:
			result.Status, result.Error = wordSkipped, failure
			answer.Skipped++
		default:
			result.Status, result.Error = wordFailed, failure
			answer.Failed++
		}
		s.recordChildCancellations(ctx, lo.Ternary(seen[ids[i]], 0, item.Below))
		seen[ids[i]] = true
		answer.Results = append(answer.Results, result)
	}
	s.auditBulk(ctx, changed, len(ids), bulkActions{
		called: domain.AuditActionRunBulkCancelled, pipeline: domain.AuditActionPipelineRunBulkCancelled,
	}, map[string]any{wordCanceled: answer.Canceled, wordSkipped: answer.Skipped, wordFailed: answer.Failed})
	return &BulkCancelRunsOutput{Body: answer}, nil
}

// cancelByFilter cancels the runs of jobs that match the filter and have not started.
func (s *Server) cancelByFilter(ctx context.Context, filter BulkCancelFilter, reason string) (*BulkCancelRunsOutput, error) {
	if filter == (BulkCancelFilter{}) {
		return nil, invalidBody("the filter needs at least one field")
	}
	if filter.Status != "" {
		if _, err := domain.ParseRunState(string(filter.Status)); err != nil {
			return nil, huma.Error400BadRequest("status is invalid")
		}
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	if environmentIDFromContext(ctx) != "" {
		if filter.JobID == "" {
			return nil, huma.Error403Forbidden("a key of one environment has to name a job_id in the filter")
		}
		if err := s.requireJobOrItsRuns(ctx, scope, filter.JobID); err != nil {
			return nil, err
		}
	}
	canceler, ok := s.pipelineCallback.(runFilterCanceler)
	if !ok {
		return nil, errRunControlsMissing
	}
	by := runs.Request{Reason: reason}
	canceled, err := canceler.CancelJobRunsByFilter(ctx, scope, store.BulkCancelFilter{
		JobID: filter.JobID, BatchID: filter.BatchID, TriggeredBy: filter.TriggeredBy, Status: filter.Status,
	}, time.Now(), by.CancelReason())
	if err != nil {
		return nil, internalError("failed to cancel runs", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionRunBulkCancelledAll, resourceRun, "", map[string]any{
		fieldProjectID:   projectIDFromContext(ctx),
		wordCanceled:     len(canceled),
		fieldJobID:       filter.JobID,
		fieldBatchID:     filter.BatchID,
		fieldTriggeredBy: filter.TriggeredBy,
		fieldStatus:      string(filter.Status),
	})
	return &BulkCancelRunsOutput{Body: BulkCancelResponse{
		Results: lo.Map(canceled, func(id string, _ int) BulkCancelResult {
			return BulkCancelResult{RunID: id, Kind: domain.RunKindJob, Status: wordCanceled}
		}),
		Total: len(canceled), Canceled: len(canceled), HasMore: len(canceled) >= store.BulkCancelLimit,
	}}, nil
}

// runFilterCanceler cancels the job runs that match a filter, with the runs below them and what their end does to
// pipeline steps and job dependents.
type runFilterCanceler interface {
	CancelJobRunsByFilter(ctx context.Context, scope store.TenantScope, f store.BulkCancelFilter, now time.Time, reason string) ([]string, error)
}

var _ runFilterCanceler = (*pipelines.StepCallback)(nil)

// requireJobOrItsRuns admits a bound key that names a job of its environment, or
// one that has since moved away and left runs there. The cancel itself takes only
// the runs of the key's environment.
func (s *Server) requireJobOrItsRuns(ctx context.Context, scope store.TenantScope, jobID string) error {
	_, err := s.findJob(ctx, jobID)
	if err == nil {
		return nil
	}
	if missing := lookupError(err, store.ErrJobNotFound, "job not found", "failed to get job"); !isNotFoundAnswer(missing) {
		return missing
	}
	list, err := s.anyRunStore().ListRunsOfAnyKind(ctx, scope, store.RunFilter{TargetID: jobID, Limit: 1})
	if err != nil {
		return internalError("failed to list runs", err)
	}
	if len(list) == 0 {
		return huma.Error404NotFound("job not found")
	}
	return nil
}

func isNotFoundAnswer(err error) bool {
	status, ok := err.(huma.StatusError) //nolint:errorlint // It is asked about an error this package just made.
	return ok && status.GetStatus() == http.StatusNotFound
}

// BulkReplayRunsRequest names the runs to replay and where each replay starts.
type BulkReplayRunsRequest struct {
	RunIDs []string `json:"run_ids" minItems:"1" maxItems:"500" doc:"The runs to replay, of any kind, at most 500."`
	From   string   `json:"from" enum:"start,unfinished" doc:"Where every replay starts, as in the replay of one run. Only a pipeline run has unfinished."`
}

// BulkReplayResult is what the replay made of one run.
type BulkReplayResult struct {
	RunID       string         `json:"run_id" doc:"The id as it was sent."`
	Status      string         `json:"status" enum:"replayed,skipped,failed" doc:"skipped is a run that has not ended, or a dead letter that was replayed before."`
	ReplayRunID string         `json:"replay_run_id,omitempty" doc:"The run that replays it. For a dead letter that was replayed before, the first one."`
	Kind        domain.RunKind `json:"kind,omitempty"`
	Error       *BulkItemError `json:"error,omitempty"`
}

// BulkReplayResponse is the result of each run of a bulk replay.
type BulkReplayResponse struct {
	Results  []BulkReplayResult `json:"results"`
	Total    int                `json:"total"`
	Replayed int                `json:"replayed"`
	Skipped  int                `json:"skipped"`
	Failed   int                `json:"failed"`
}

type BulkReplayRunsInput struct {
	Body BulkReplayRunsRequest
}

type BulkReplayRunsOutput struct {
	Body BulkReplayResponse
}

func (s *Server) handleBulkReplayRuns(ctx context.Context, input *BulkReplayRunsInput) (*BulkReplayRunsOutput, error) {
	if s.runControls == nil {
		return nil, errRunControlsMissing
	}
	ids, err := bulkRunIDs(input.Body.RunIDs)
	if err != nil {
		return nil, err
	}
	req, err := ReplayRunRequest{From: input.Body.From}.request(ctx, "POST /v2/runs/bulk-replay")
	if err != nil {
		return nil, err
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	replays, err := s.runControls.ReplayAll(ctx, scope, ids, req)
	if err != nil {
		return nil, s.runOperationError(ctx, err, "failed to replay runs")
	}
	answer := BulkReplayResponse{Results: make([]BulkReplayResult, 0, len(replays)), Total: len(replays)}
	replayed := make(map[domain.RunKind][]string)
	seen := make(map[string]bool, len(replays))
	for i, item := range replays {
		result := BulkReplayResult{RunID: input.Body.RunIDs[i], Kind: item.Kind, ReplayRunID: item.RunID}
		failure := s.bulkItemFailure(ctx, "bulk replay run", item.Err, ids[i])
		switch {
		case failure == nil:
			result.Status = fieldReplayed
			if !seen[ids[i]] {
				answer.Replayed++
				replayed[item.Kind] = append(replayed[item.Kind], ids[i])
			}
		case failure.Code == ErrorCodeInvalidRunStatus, failure.ReplayRunID != "":
			result.Status, result.Error, result.ReplayRunID = wordSkipped, failure, failure.ReplayRunID
			answer.Skipped++
		default:
			result.Status, result.Error = wordFailed, failure
			answer.Failed++
		}
		seen[ids[i]] = true
		answer.Results = append(answer.Results, result)
	}
	s.auditBulk(ctx, replayed, len(ids), bulkActions{
		called: domain.AuditActionRunBulkReplayed, pipeline: domain.AuditActionPipelineRunBulkReplayed,
	}, map[string]any{fieldReplayed: answer.Replayed, wordSkipped: answer.Skipped, wordFailed: answer.Failed})
	return &BulkReplayRunsOutput{Body: answer}, nil
}

// bulkRunIDs checks how many runs a bulk request names. The handler changes the list it gets.
func bulkRunIDs(sent []string) ([]string, error) {
	if len(sent) == 0 || len(sent) > maxBulkRuns {
		return nil, invalidBody(fmt.Sprintf("run_ids takes 1 to %d runs", maxBulkRuns))
	}
	return slices.Clone(sent), nil
}

func invalidBody(message string) error {
	return &typedAPIError{status: http.StatusUnprocessableEntity, apiError: APIError{Code: ErrorCodeValidationFailed, Message: message}}
}

// bulkItemFailure is why a run of a bulk request was not done, nil for one that was. One that failed through a fault of
// the server names the request, so that its line in the log is found, and keeps the answer out of the idempotency
// cache, so that the same request tries it again.
func (s *Server) bulkItemFailure(ctx context.Context, op string, err error, runID string) *BulkItemError {
	if err == nil {
		return nil
	}
	answer := answerOf(s.runOperationError(ctx, err, "failed to do it"))
	failure := &BulkItemError{
		Code: answer.body.Code, Message: answer.body.Message, Details: answer.body.Details, ReplayRunID: answer.body.ReplayRunID,
	}
	if failure.Code == "" {
		failure.Code = defaultErrorCode(answer.status)
	}
	if answer.status < http.StatusInternalServerError {
		slog.DebugContext(ctx, op, fieldRunID, runID, fieldError, err)
		return failure
	}
	answer.cause = err
	answer.log(ctx, op, fieldRunID, runID)
	forgetIdempotentResult(ctx)
	if answer.status == http.StatusInternalServerError {
		failure.Message = "internal error"
	}
	failure.Message = fmt.Sprintf("%s (request id %s)", failure.Message, chimw.GetReqID(ctx))
	return failure
}

// bulkActions are the two actions the Record keeps of one bulk operation.
type bulkActions struct{ called, pipeline string }

// auditBulk records a bulk operation: one entry for the pipeline runs it changed, and one for the others. A request that
// changed nothing is one entry too.
func (s *Server) auditBulk(ctx context.Context, changed map[domain.RunKind][]string, requested int, actions bulkActions, counts map[string]any) {
	called := slices.Concat(changed[domain.RunKindJob], changed[domain.RunKindWorkflow])
	ofPipelines := changed[domain.RunKindPipeline]
	if len(called) > 0 || len(ofPipelines) == 0 {
		s.emitAuditEvent(ctx, actions.called, resourceRun, "", lo.Assign(counts, map[string]any{
			fieldCount: len(called), fieldTotal: requested, fieldRunIDs: called,
		}))
	}
	if len(ofPipelines) > 0 {
		s.emitAuditEvent(ctx, actions.pipeline, resourcePipelineRun, "", lo.Assign(counts, map[string]any{
			fieldCount: len(ofPipelines), fieldTotal: requested, fieldPipelineRunIDs: ofPipelines,
		}))
	}
}
