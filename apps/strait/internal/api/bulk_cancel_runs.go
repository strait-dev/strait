package api

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

type BulkCancelRequest struct {
	RunIDs []string `json:"run_ids" validate:"required,min=1" doc:"Runs to cancel, at most 100. Each is a run's UUID or its public id, such as run_01h455vb4pex5vsknk084sn02q."`
}

type BulkCancelResult struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

type BulkCancelResponse struct {
	Results  []BulkCancelResult `json:"results"`
	Total    int                `json:"total"`
	Canceled int                `json:"canceled"`
	Skipped  int                `json:"skipped" doc:"Runs that had already finished"`
	Failed   int                `json:"failed"`
}

type BulkCancelRunsInput struct {
	Body BulkCancelRequest
}

type BulkCancelRunsOutput struct {
	Body BulkCancelResponse
}

func (s *Server) handleBulkCancelRuns(ctx context.Context, input *BulkCancelRunsInput) (*BulkCancelRunsOutput, error) {
	req := input.Body
	if len(req.RunIDs) > 100 {
		return nil, huma.Error400BadRequest("maximum 100 run IDs per bulk cancel request")
	}
	runIDs, err := s.readRunIDList(req.RunIDs)
	if err != nil {
		return nil, err
	}

	// Fetch once, then partition locally so the response preserves the
	// caller's requested run IDs and reports per-run failures.
	runsMap, err := s.readBulkRuns(ctx, runIDs)
	if err != nil {
		return nil, internalError("failed to fetch runs", err)
	}

	canceled := 0
	canceledByProject := make(map[string][]string)
	selection := s.selectBulkCancelableRuns(ctx, runIDs, runsMap)

	if len(selection.cancelableIDs) > 0 {
		now := time.Now()
		cancelResults, cancelErr := s.cancelSelectedRuns(ctx, selection.cancelableIDs, runsMap, now)
		if cancelErr != nil {
			return nil, internalError("failed to cancel runs", cancelErr)
		}

		for _, result := range cancelResults {
			if run := runsMap[result.ID]; run != nil && run.ProjectID != "" {
				canceledByProject[run.ProjectID] = append(canceledByProject[run.ProjectID], result.ID)
			}
		}
		canceled = selection.appendStoreResults(cancelResults)
		s.reportMissedBulkCancels(ctx, &selection, cancelResults)

		// Child cancellation is best-effort: parent cancellation has already
		// succeeded, and retrying the whole request would duplicate results.
		s.cancelChildrenOfSelectedRuns(ctx, selection.cancelableIDs, runsMap, now)
	}

	s.recordBulkCancelAudit(ctx, len(req.RunIDs), canceled, selection, canceledByProject)

	selection.nameAsSent(runIDs, req.RunIDs)

	return &BulkCancelRunsOutput{
		Body: BulkCancelResponse{
			Results:  selection.results,
			Total:    len(req.RunIDs),
			Canceled: canceled,
			Skipped:  selection.skipped,
			Failed:   selection.failed,
		},
	}, nil
}

func (s *Server) recordBulkCancelAudit(ctx context.Context, requested, canceled int, selection bulkCancelSelection, canceledByProject map[string][]string) {
	if len(canceledByProject) > 0 {
		for _, projectID := range slices.Sorted(maps.Keys(canceledByProject)) {
			projectCanceled := len(canceledByProject[projectID])
			s.emitAuditEvent(auditContextWithProject(ctx, projectID), domain.AuditActionRunBulkCancelled, "run", "", map[string]any{
				fieldTotal:   projectCanceled,
				wordCanceled: projectCanceled,
				wordSkipped:  0,
				wordFailed:   0,
			})
		}
		return
	}
	s.emitAuditEvent(ctx, domain.AuditActionRunBulkCancelled, "run", "", map[string]any{
		fieldTotal:   requested,
		wordCanceled: canceled,
		wordSkipped:  selection.skipped,
		wordFailed:   selection.failed,
	})
}

// readBulkRuns returns the named runs the caller may see. A call with no project context is an
// internal one, which reads them wherever they are and writes each project under its own scope.
func (s *Server) readBulkRuns(ctx context.Context, ids []string) (map[string]*domain.JobRun, error) {
	if projectIDFromContext(ctx) == "" {
		return s.runStore().GetRunsByIDs(ctx, ids)
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	return s.runStore().GetRunsByIDsScoped(ctx, scope, ids)
}

// cancelSelectedRuns cancels the selected runs one project at a time, each under that project's scope.
func (s *Server) cancelSelectedRuns(ctx context.Context, ids []string, runsMap map[string]*domain.JobRun, finishedAt time.Time) ([]store.BulkCancelResult, error) {
	byProject := lo.GroupBy(ids, func(id string) string { return runsMap[id].ProjectID })
	results := make([]store.BulkCancelResult, 0, len(ids))
	for _, projectID := range slices.Sorted(maps.Keys(byProject)) {
		scope, err := requestScopeIn(ctx, projectID)
		if err != nil {
			return nil, err
		}
		canceled, err := s.runCanceler().CancelJobRuns(ctx, scope, byProject[projectID], finishedAt, "canceled by user (bulk)")
		if err != nil {
			return nil, fmt.Errorf("cancel runs: %w", err)
		}
		results = append(results, canceled...)
	}
	return results, nil
}

// cancelChildrenOfSelectedRuns cancels the children of the selected runs one project at a time, each
// under that project's scope.
func (s *Server) cancelChildrenOfSelectedRuns(ctx context.Context, ids []string, runsMap map[string]*domain.JobRun, finishedAt time.Time) {
	byProject := lo.GroupBy(ids, func(id string) string { return runsMap[id].ProjectID })
	for _, projectID := range slices.Sorted(maps.Keys(byProject)) {
		scope, err := requestProjectScope(projectID)
		if err != nil {
			slog.Error("failed to cancel child runs in bulk", fieldError, err)
			continue
		}
		canceled, err := s.runStore().CancelChildRunsByParentIDsScoped(ctx, scope, byProject[projectID], finishedAt, "parent run canceled (bulk)")
		if err != nil {
			slog.Error("failed to cancel child runs in bulk", fieldProjectID, projectID, fieldError, err)
			continue
		}
		if canceled > 0 {
			s.releaseDependentsOf(ctx, s.nextChildCancellationParents(ctx, scope, byProject[projectID]))
		}
	}
}

type bulkCancelSelection struct {
	results       []BulkCancelResult
	cancelableIDs []string
	skipped       int
	failed        int
}

func (s *Server) selectBulkCancelableRuns(ctx context.Context, runIDs []string, runsMap map[string]*domain.JobRun) bulkCancelSelection {
	selection := bulkCancelSelection{
		results:       make([]BulkCancelResult, 0, len(runIDs)),
		cancelableIDs: make([]string, 0, len(runIDs)),
	}
	for _, runID := range runIDs {
		run, ok := runsMap[runID]
		if !ok || run == nil {
			selection.appendFailure(runID, "run not found")
			continue
		}
		if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
			selection.appendFailure(runID, "run not found")
			continue
		}
		if run.Status.IsFinal() {
			selection.appendSkipped(runID, run.Status)
			continue
		}
		// A workflow run is canceled by its own route, which also cancels the call that holds it
		// (specs/workflowcall, rule 4); the store leaves it out of a bulk cancel too.
		if err := s.refuseWorkflowRun(ctx, run, runOperationCancel); err != nil {
			selection.appendFailure(runID, err.Error())
			continue
		}
		selection.cancelableIDs = append(selection.cancelableIDs, runID)
	}
	return selection
}

// nameAsSent puts the id the caller wrote in the result of each run. A run named
// twice takes its spellings in the order they came.
func (s *bulkCancelSelection) nameAsSent(runIDs, sent []string) {
	spellings := make(map[string][]string, len(runIDs))
	for i, id := range runIDs {
		spellings[id] = append(spellings[id], sent[i])
	}
	for i, result := range s.results {
		left := spellings[result.ID]
		if len(left) == 0 {
			continue
		}
		s.results[i].ID = left[0]
		if len(left) > 1 {
			spellings[result.ID] = left[1:]
		}
	}
}

func (s *bulkCancelSelection) appendFailure(id, errMsg string) {
	s.results = append(s.results, BulkCancelResult{ID: id, Status: wordFailed, Error: errMsg})
	s.failed++
}

const bulkCancelSkipped = "skipped"

func (s *bulkCancelSelection) appendSkipped(id string, state domain.RunStateName) {
	s.results = append(s.results, BulkCancelResult{
		ID:     id,
		Status: bulkCancelSkipped,
		Error:  "run is already " + string(state),
	})
	s.skipped++
}

func (s *bulkCancelSelection) appendStoreResults(cancelResults []store.BulkCancelResult) int {
	for _, result := range cancelResults {
		s.results = append(s.results, BulkCancelResult{ID: result.ID, Status: string(domain.RunStateCanceled)})
	}
	return len(cancelResults)
}

// reportMissedBulkCancels adds a result for each run the update did not take. A
// run can finish between the first read and the update, which is a skip.
func (s *Server) reportMissedBulkCancels(ctx context.Context, selection *bulkCancelSelection, cancelResults []store.BulkCancelResult) {
	canceled := lo.SliceToMap(cancelResults, func(result store.BulkCancelResult) (string, bool) {
		return result.ID, true
	})
	missed := lo.Filter(selection.cancelableIDs, func(id string, _ int) bool { return !canceled[id] })
	if len(missed) == 0 {
		return
	}
	current, err := s.readBulkRuns(ctx, missed)
	if err != nil {
		slog.Warn("bulk cancel: could not read the runs that were not canceled", fieldError, err)
	}
	for _, id := range missed {
		if run := current[id]; run != nil && run.Status.IsFinal() {
			selection.appendSkipped(id, run.Status)
			continue
		}
		selection.appendFailure(id, "failed to cancel (status may have changed)")
	}
}

// jobRunCanceler cancels many job runs of a tenant.
type jobRunCanceler interface {
	CancelJobRuns(ctx context.Context, scope store.TenantScope, ids []string, finishedAt time.Time, reason string) ([]store.BulkCancelResult, error)
	CancelJobRunsByFilter(ctx context.Context, scope store.TenantScope, f store.BulkCancelFilter, now time.Time, reason string) ([]string, error)
}

// The pipeline callback cancels the runs together with what their end does to
// pipeline steps and job dependents.
var _ jobRunCanceler = (*pipelines.StepCallback)(nil)

// runCanceler is the pipeline callback, or the store alone on a server without one.
func (s *Server) runCanceler() jobRunCanceler {
	if canceler, ok := s.pipelineCallback.(jobRunCanceler); ok {
		return canceler
	}
	return storeRunCanceler{runs: s.runStore()}
}

type storeRunCanceler struct{ runs RunStore }

func (c storeRunCanceler) CancelJobRuns(ctx context.Context, scope store.TenantScope, ids []string, finishedAt time.Time, reason string) ([]store.BulkCancelResult, error) {
	return c.runs.BulkCancelRunsScoped(ctx, scope, ids, finishedAt, reason)
}

func (c storeRunCanceler) CancelJobRunsByFilter(ctx context.Context, scope store.TenantScope, f store.BulkCancelFilter, now time.Time, reason string) ([]string, error) {
	return c.runs.BulkCancelByFilterScoped(ctx, scope, f, now, reason)
}
