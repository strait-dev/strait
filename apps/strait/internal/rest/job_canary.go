package rest

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// jobCanaryStore is the part of the store that splits a job's new runs between
// two of its versions.
type jobCanaryStore interface {
	CreateJobCanary(ctx context.Context, scope store.ProjectScope, canary *domain.CanaryDeployment) error
	GetLatestJobCanary(ctx context.Context, scope store.ProjectScope, jobID string) (*domain.CanaryDeployment, error)
	SetJobCanaryTraffic(ctx context.Context, scope store.ProjectScope, jobID string, trafficPct int) (*domain.CanaryDeployment, error)
	RollBackJobCanary(ctx context.Context, scope store.ProjectScope, jobID string) (*domain.CanaryDeployment, error)
}

var _ jobCanaryStore = (*store.Queries)(nil)

type CreateJobCanaryRequest struct {
	SourceVersion int `json:"source_version" validate:"required,min=1" doc:"The version that keeps the rest of the runs"`
	TargetVersion int `json:"target_version" validate:"required,min=1" doc:"The version under test, which must be the job's current version"`
	TrafficPct    int `json:"traffic_pct" validate:"min=0,max=100" doc:"Percent of new runs sent to the target version"`
}

type CreateJobCanaryInput struct {
	JobID string `path:"job_id"`
	Body  CreateJobCanaryRequest
}

type UpdateJobCanaryInput struct {
	JobID string `path:"job_id"`
	Body  UpdateCanaryRequest
}

type JobCanaryInput struct {
	JobID string `path:"job_id"`
}

type JobCanaryOutput struct {
	Body *domain.CanaryDeployment
}

// jobForCanary loads a job the caller may reach and the store scope of its project.
func (s *Server) jobForCanary(ctx context.Context, jobID string) (*domain.Job, jobCanaryStore, store.ProjectScope, error) {
	var none store.ProjectScope
	job, err := s.ownedJob(ctx, jobID)
	if err != nil {
		return nil, nil, none, err
	}
	canaries, ok := s.store.(jobCanaryStore)
	if !ok {
		return nil, nil, none, huma.Error500InternalServerError("job canaries are not available")
	}
	scope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return nil, nil, none, internalError("failed to scope job", err)
	}
	return job, canaries, scope, nil
}

func jobCanaryError(err error) error {
	switch {
	case errors.Is(err, store.ErrCanaryNotFound):
		return huma.Error404NotFound("no canary found for this job")
	case errors.Is(err, store.ErrCanaryAlreadyActive):
		return huma.Error409Conflict("an active canary already exists for this job")
	case errors.Is(err, store.ErrJobVersionNotFound):
		return huma.Error404NotFound("job version not found")
	default:
		return internalError("failed to access job canary", err)
	}
}

// checkCanarySource holds a canary that sends runs to an older version to
// requireSecretsWriteToRunVersion.
func (s *Server) checkCanarySource(ctx context.Context, job *domain.Job, version int) error {
	if s.hasProjectPermission(ctx, domain.PermissionSecretsWrite) {
		return nil
	}
	source, err := s.jobAtVersion(ctx, job, version)
	if err != nil {
		return err
	}
	return s.requireSecretsWriteToRunVersion(ctx, job, source)
}

// checkCanaryReturn is checkCanarySource for a change of a canary that sends every run to its
// target. A canary whose source version already gets runs is not held: the change sends the secrets
// nowhere new, and a rollback has to work in a hurry.
func (s *Server) checkCanaryReturn(ctx context.Context, canaries jobCanaryStore, scope store.ProjectScope, job *domain.Job) error {
	canary, err := canaries.GetLatestJobCanary(ctx, scope, job.ID)
	if err != nil {
		return jobCanaryError(err)
	}
	if canary.Status != string(domain.CanaryActive) || canary.TrafficPct < 100 {
		return nil
	}
	return s.checkCanarySource(ctx, job, canary.SourceVersion)
}

func (s *Server) handleCreateJobCanary(ctx context.Context, input *CreateJobCanaryInput) (*JobCanaryOutput, error) {
	req := input.Body
	job, canaries, scope, err := s.jobForCanary(ctx, input.JobID)
	if err != nil {
		return nil, err
	}
	if req.SourceVersion == req.TargetVersion {
		return nil, huma.Error400BadRequest("source and target versions must be different")
	}
	if req.TargetVersion != job.Version {
		return nil, huma.Error400BadRequest("target_version must be the job's current version")
	}
	if err := s.checkCanarySource(ctx, job, req.SourceVersion); err != nil {
		return nil, err
	}

	canary := &domain.CanaryDeployment{
		JobID:         job.ID,
		SourceVersion: req.SourceVersion,
		TargetVersion: req.TargetVersion,
		TrafficPct:    req.TrafficPct,
	}
	if err := canaries.CreateJobCanary(ctx, scope, canary); err != nil {
		return nil, jobCanaryError(err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionJobCanaryCreated, "canary_deployment", canary.ID, map[string]any{
		fieldJobID:       job.ID,
		"source_version": req.SourceVersion,
		"target_version": req.TargetVersion,
		fieldTrafficPct:  req.TrafficPct,
	})
	return &JobCanaryOutput{Body: canary}, nil
}

func (s *Server) handleGetJobCanary(ctx context.Context, input *JobCanaryInput) (*JobCanaryOutput, error) {
	job, canaries, scope, err := s.jobForCanary(ctx, input.JobID)
	if err != nil {
		return nil, err
	}
	canary, err := canaries.GetLatestJobCanary(ctx, scope, job.ID)
	if err != nil {
		return nil, jobCanaryError(err)
	}
	return &JobCanaryOutput{Body: canary}, nil
}

func (s *Server) handleUpdateJobCanary(ctx context.Context, input *UpdateJobCanaryInput) (*JobCanaryOutput, error) {
	job, canaries, scope, err := s.jobForCanary(ctx, input.JobID)
	if err != nil {
		return nil, err
	}
	if err := s.checkCanaryReturn(ctx, canaries, scope, job); err != nil {
		return nil, err
	}
	canary, err := canaries.SetJobCanaryTraffic(ctx, scope, job.ID, input.Body.TrafficPct)
	if err != nil {
		return nil, jobCanaryError(err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionJobCanaryUpdated, "canary_deployment", canary.ID, map[string]any{
		fieldJobID:      job.ID,
		fieldTrafficPct: input.Body.TrafficPct,
	})
	return &JobCanaryOutput{Body: canary}, nil
}

func (s *Server) handleRollbackJobCanary(ctx context.Context, input *JobCanaryInput) (*JobCanaryOutput, error) {
	job, canaries, scope, err := s.jobForCanary(ctx, input.JobID)
	if err != nil {
		return nil, err
	}
	if err := s.checkCanaryReturn(ctx, canaries, scope, job); err != nil {
		return nil, err
	}
	canary, err := canaries.RollBackJobCanary(ctx, scope, job.ID)
	if err != nil {
		return nil, jobCanaryError(err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionJobCanaryRolledBack, "canary_deployment", canary.ID, map[string]any{
		fieldJobID: job.ID,
	})
	return &JobCanaryOutput{Body: canary}, nil
}
