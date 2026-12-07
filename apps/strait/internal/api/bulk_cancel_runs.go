package api

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"
)

type BulkCancelRequest struct {
	RunIDs []string `json:"run_ids" validate:"required,min=1"`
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
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}

	if len(req.RunIDs) > 100 {
		return nil, huma.Error400BadRequest("maximum 100 run IDs per bulk cancel request")
	}

	// Fetch once, then partition locally so the response preserves the
	// caller's requested run IDs and reports per-run failures.
	runsMap, err := s.store.GetRunsByIDs(ctx, req.RunIDs)
	if err != nil {
		return nil, huma.Error500InternalServerError("failed to fetch runs")
	}

	canceled := 0
	selection := s.selectBulkCancelableRuns(ctx, req.RunIDs, runsMap)

	if len(selection.cancelableIDs) > 0 {
		now := time.Now()
		cancelResults, cancelErr := s.store.BulkCancelRuns(ctx, selection.cancelableIDs, now, "canceled by user (bulk)")
		if cancelErr != nil {
			return nil, huma.Error500InternalServerError("failed to cancel runs")
		}

		canceled = selection.appendStoreResults(cancelResults)
		s.reportMissedBulkCancels(ctx, &selection, cancelResults)

		// Child cancellation is best-effort: parent cancellation has already
		// succeeded, and retrying the whole request would duplicate results.
		if _, err := s.store.CancelChildRunsByParentIDs(ctx, selection.cancelableIDs, now, "parent run canceled (bulk)"); err != nil {
			slog.Error("failed to cancel child runs in bulk", "error", err)
		}
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunBulkCancelled, "run", "", map[string]any{
		"total":    len(req.RunIDs),
		"canceled": canceled,
		"skipped":  selection.skipped,
		"failed":   selection.failed,
	})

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
			selection.appendFailure(runID, "failed", "run not found")
			continue
		}
		if err := requireProjectMatch(ctx, run.ProjectID); err != nil {
			selection.appendFailure(runID, "failed", "run not found")
			continue
		}
		if err := s.requireRunEnvironmentMatch(ctx, run); err != nil {
			selection.appendFailure(runID, "failed", "run not found")
			continue
		}
		if run.Status.IsFinal() {
			selection.appendSkipped(runID, run.Status)
			continue
		}
		selection.cancelableIDs = append(selection.cancelableIDs, runID)
	}
	return selection
}

func (s *Server) requireRunEnvironmentMatch(ctx context.Context, run *domain.JobRun) error {
	if environmentIDFromContext(ctx) == "" || run == nil {
		return nil
	}
	job, err := s.store.GetJob(ctx, run.JobID)
	if err != nil {
		return err
	}
	if err := requireProjectMatch(ctx, job.ProjectID); err != nil {
		return err
	}
	return requireEnvironmentMatch(ctx, job.EnvironmentID)
}

func (s *bulkCancelSelection) appendFailure(id, status, errMsg string) {
	s.results = append(s.results, BulkCancelResult{ID: id, Status: status, Error: errMsg})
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
	current, err := s.store.GetRunsByIDs(ctx, missed)
	if err != nil {
		slog.Warn("bulk cancel: could not read the runs that were not canceled", "error", err)
	}
	for _, id := range missed {
		if run := current[id]; run != nil && run.Status.IsFinal() {
			selection.appendSkipped(id, run.Status)
			continue
		}
		selection.appendFailure(id, "failed", "failed to cancel (status may have changed)")
	}
}
