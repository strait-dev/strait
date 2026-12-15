package api

import (
	"context"
	"log/slog"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

// maxCancelDepth limits recursive child cancellation to prevent runaway traversal.
const maxCancelDepth = 20

const childCancelPageLimit = 100

// cancelChildRunsRecursive uses CancelChildRunsByParentIDs to bulk-cancel
// children at each depth level, avoiding N+1 individual UpdateRunStatus calls.
func (s *Server) cancelChildRunsRecursive(ctx context.Context, scope store.ProjectScope, parentRunID string) int64 {
	now := time.Now()
	parentIDs := []string{parentRunID}
	var total int64

	for depth := range maxCancelDepth {
		select {
		case <-ctx.Done():
			return total
		default:
		}

		if len(parentIDs) == 0 {
			break
		}

		canceled, err := s.runStore().CancelChildRunsByParentIDsScoped(ctx, scope, parentIDs, now, "parent run canceled")
		if err != nil {
			slog.Error("failed to bulk cancel child runs", "depth", depth, "parent_count", len(parentIDs), fieldError, err)
			break
		}
		if canceled == 0 {
			break
		}
		total += canceled

		children := s.nextChildCancellationParents(ctx, scope, parentIDs)
		s.releaseDependentsOf(ctx, children)
		parentIDs = lo.Map(children, func(child domain.JobRun, _ int) string { return child.ID })
	}

	return total
}

func (s *Server) nextChildCancellationParents(ctx context.Context, scope store.ProjectScope, parentIDs []string) []domain.JobRun {
	var all []domain.JobRun
	for _, parentID := range parentIDs {
		var cursor *domain.PageCursor
		for {
			children, err := s.runStore().ListChildRunsScoped(ctx, scope, parentID, childCancelPageLimit, cursor)
			if err != nil || len(children) == 0 {
				break
			}
			all = append(all, children...)
			last := children[len(children)-1]
			cursor = new(domain.NewPageCursor(last.CreatedAt, last.ID))
		}
	}
	return all
}

// dependentReleaser queues the runs that waited for jobs whose runs have ended.
type dependentReleaser interface {
	ReleaseDependents(ctx context.Context, jobIDs ...string)
}

var _ dependentReleaser = (*pipelines.StepCallback)(nil)

// releaseDependentsOf releases what waited for the jobs of the runs, which a cancel
// ended without reporting each one to the pipeline callback.
func (s *Server) releaseDependentsOf(ctx context.Context, runs []domain.JobRun) {
	if releaser, ok := s.pipelineCallback.(dependentReleaser); ok {
		releaser.ReleaseDependents(ctx, lo.Map(runs, func(run domain.JobRun, _ int) string { return run.JobID })...)
	}
}
