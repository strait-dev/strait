package api

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

// cancelUnfinishedBelow cancels the unfinished runs of the project below a run that is canceled
// already. A cancel ends a run with the runs below it, so there is nothing to cancel unless they were
// left when the run was canceled another way.
func (s *Server) cancelUnfinishedBelow(ctx context.Context, run *domain.JobRun) error {
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return err
	}
	canceled, err := s.runStore().CancelDescendantsOfRunsScoped(ctx, scope, []string{run.ID}, time.Now(), reasonParentCanceled)
	if err != nil {
		return internalError("failed to cancel child runs", err)
	}
	if canceled.Count == 0 {
		return nil
	}
	if releaser, ok := s.pipelineCallback.(dependentReleaser); ok {
		releaser.ReleaseDependents(ctx, canceled.JobIDs...)
	}
	s.recordChildCancellations(ctx, canceled.Count)
	s.emitAuditEvent(ctx, domain.AuditActionRunCancelled, "run", run.ID, map[string]any{
		fieldJobID:            run.JobID,
		fieldPreviousStatus:   string(run.Status),
		fieldChildrenCanceled: canceled.Count,
	})
	return nil
}

const (
	reasonParentCanceled  = "parent run canceled"
	fieldChildrenCanceled = "children_canceled"
)

func (s *Server) recordChildCancellations(ctx context.Context, count int64) {
	if count > 0 && s.metrics != nil {
		s.metrics.ChildCancellationsTotal.Add(ctx, count)
	}
}

// dependentReleaser queues the runs that waited for jobs whose runs have ended.
type dependentReleaser interface {
	ReleaseDependents(ctx context.Context, jobIDs ...string)
}

var _ dependentReleaser = (*pipelines.StepCallback)(nil)

// cancelRunForRequest cancels a run that is in run.Status together with the runs below it, and
// returns how many of those it canceled.
func (s *Server) cancelRunForRequest(ctx context.Context, run *domain.JobRun, finishedAt time.Time, reason string) (int64, error) {
	scope, err := requestScopeIn(ctx, run.ProjectID)
	if err != nil {
		return 0, err
	}
	return s.runCanceler().CancelJobRun(ctx, scope, run.ID, run.Status, finishedAt, reason)
}

func (c storeRunCanceler) CancelJobRun(ctx context.Context, scope store.TenantScope, id string, from domain.RunStateName, finishedAt time.Time, reason string) (int64, error) {
	if err := c.runs.UpdateRunStatusScoped(ctx, scope, id, from, domain.RunStateCanceled, map[string]any{
		fieldFinishedAt: finishedAt,
		fieldError:      reason,
	}); err != nil {
		return 0, err
	}
	below, err := c.runs.CancelDescendantsOfRunsScoped(ctx, scope, []string{id}, finishedAt, reasonParentCanceled)
	return below.Count, err
}
