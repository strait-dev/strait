package api

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// DeleteJobInput is the typed input for deleting a job.
type DeleteJobInput struct {
	JobID string `path:"jobID"`
}

func (s *Server) handleDeleteJob(ctx context.Context, input *DeleteJobInput) (*struct{}, error) {
	job, err := s.tenantJob(ctx, input.JobID)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return nil, huma.Error404NotFound("job not found")
		}
		return nil, internalError("failed to get job", err)
	}
	if err := requireProjectMatch(ctx, job.ProjectID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}
	if err := requireEnvironmentMatch(ctx, job.EnvironmentID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}

	scope, err := requestScopeIn(ctx, job.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.store.DeleteJob(ctx, scope, input.JobID); err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return nil, huma.Error404NotFound("job not found")
		}
		if errors.Is(err, store.ErrJobHasActiveRuns) {
			return nil, huma.Error409Conflict("job has active runs — cancel them first or wait for completion")
		}
		return nil, internalError("failed to delete job", err)
	}
	s.invalidateWorkerJobCache(ctx, input.JobID, time.Now().UnixNano())

	slog.Info("job deleted",
		fieldJobID, input.JobID,
		"actor", actorFromContext(ctx),
		fieldProjectID, projectIDFromContext(ctx))
	s.emitAuditEvent(ctx, domain.AuditActionJobDeleted, fieldJob, input.JobID, nil)

	return noBody[struct{}]()
}
