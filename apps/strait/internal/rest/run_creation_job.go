package rest

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

func (s *Server) loadTriggerJob(ctx context.Context, jobID string) (*domain.Job, error) {
	job, err := s.loadRunCreationJob(ctx, jobID, "trigger_job.project_match", "handleTriggerJob")
	if err != nil {
		return nil, err
	}
	if err := ensureJobTriggerable(job); err != nil {
		return nil, err
	}
	if err := s.requireRunTargetAllowed(ctx, job.ProjectID, job); err != nil {
		return nil, err
	}
	return job, nil
}

func (s *Server) loadRunCreationJob(ctx context.Context, jobID, auditAction, handlerName string) (*domain.Job, error) {
	if err := validateRunCreationJobID(jobID); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	job, err := findJobWith(ctx, jobID, s.getRunCreationJob)
	if err != nil {
		return nil, lookupError(err, store.ErrJobNotFound, "job not found", "failed to get job")
	}
	s.emitInternalSecretBypassAuditIfProjectless(ctx, job.ProjectID, auditAction, handlerName, fieldJob, job.ID)
	return job, nil
}

func (s *Server) getRunCreationJob(ctx context.Context, jobID string) (*domain.Job, error) {
	if s.apiJobCache != nil {
		return s.apiJobCache.Get(ctx, jobID)
	}
	return s.tenantJob(ctx, jobID)
}
