package rest

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/store"
)

type CreateJobDependencyRequest struct {
	DependsOnJobID string `json:"depends_on_job_id" validate:"required"`
	Condition      string `json:"condition,omitempty"`
}
type CreateJobDependencyInput struct {
	JobID string `path:"job_id"`
	Body  CreateJobDependencyRequest
}
type CreateJobDependencyOutput struct{ Body *domain.JobDependency }

func (s *Server) handleCreateJobDependency(ctx context.Context, input *CreateJobDependencyInput) (*CreateJobDependencyOutput, error) {
	jobID := input.JobID
	job, err := s.ownedJob(ctx, jobID)
	if err != nil {
		return nil, err
	}
	req := input.Body
	if req.DependsOnJobID == jobID {
		return nil, huma.Error400BadRequest("job cannot depend on itself")
	}
	if err := s.checkDependencyJob(ctx, req.DependsOnJobID, job.ProjectID); err != nil {
		return nil, err
	}
	condition := req.Condition
	if condition == "" {
		condition = wordCompleted
	}
	if !isValidDependencyCondition(condition) {
		return nil, huma.Error400BadRequest("condition must be one of: completed, failed, any")
	}
	dep := &domain.JobDependency{JobID: jobID, DependsOnJobID: req.DependsOnJobID, Condition: condition}
	if err := s.jobDependencyStore().CreateJobDependency(ctx, dep); err != nil {
		return nil, internalError("failed to create job dependency", err)
	}
	scope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return nil, err
	}
	s.refreshJobDependencyCacheAfterMutation(ctx, scope, jobID)
	s.emitAuditEvent(ctx, domain.AuditActionJobDependencyCreated, "job_dependency", dep.ID, map[string]any{
		fieldJobID:          jobID,
		fieldDependsOnJobID: req.DependsOnJobID,
		"condition":         condition,
	})
	return &CreateJobDependencyOutput{Body: dep}, nil
}

// checkDependencyJob refuses a dependency on a job outside the project or the
// caller's environment.
func (s *Server) checkDependencyJob(ctx context.Context, dependsOnJobID, projectID string) error {
	depJob, err := s.projectJob(ctx, dependsOnJobID)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return huma.Error400BadRequest("depends_on_job_id does not exist")
		}
		return internalError("failed to get dependency job", err)
	}
	if depJob.ProjectID != projectID {
		return huma.Error400BadRequest("dependency jobs must belong to the same project")
	}
	if err := requireEnvironmentMatch(ctx, depJob.EnvironmentID); err != nil {
		return huma.Error400BadRequest("dependency job does not belong to the authenticated environment")
	}
	return nil
}

type ListJobDependenciesInput struct {
	JobID  string `path:"job_id"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}
type ListJobDependenciesOutput struct{ Body Page[domain.JobDependency] }

func (s *Server) handleListJobDependencies(ctx context.Context, input *ListJobDependenciesInput) (*ListJobDependenciesOutput, error) {
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	job, err := s.ownedJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return nil, err
	}
	var deps []domain.JobDependency
	if cursor == nil {
		deps, err = s.listCachedJobDependencies(ctx, scope, input.JobID, limit+1)
	} else {
		deps, err = s.jobDependencyStore().ListJobDependenciesScoped(ctx, scope, input.JobID, limit+1, cursor)
	}
	if err != nil {
		return nil, internalError("failed to list job dependencies", err)
	}
	return &ListJobDependenciesOutput{Body: paginatedResult(deps, limit, func(d domain.JobDependency) string { return rowCursor(d.CreatedAt, d.ID) })}, nil
}

// jobDependencyLoader loads the dependencies of a job of the scope's project for the cache.
func (s *Server) jobDependencyLoader(scope store.ProjectScope) func(context.Context, jobDepsCacheKey) (straitcache.Versioned[[]domain.JobDependency], error) {
	return func(loadCtx context.Context, loadKey jobDepsCacheKey) (straitcache.Versioned[[]domain.JobDependency], error) {
		deps, err := s.jobDependencyStore().ListJobDependenciesScoped(loadCtx, scope, loadKey.JobID, loadKey.Limit, nil)
		if err != nil {
			return straitcache.Versioned[[]domain.JobDependency]{}, err
		}
		version, err := s.jobDependencyListVersion(loadCtx, scope, loadKey.JobID, deps)
		if err != nil {
			return straitcache.Versioned[[]domain.JobDependency]{}, err
		}
		return straitcache.Versioned[[]domain.JobDependency]{Value: deps, Version: version}, nil
	}
}

func (s *Server) listCachedJobDependencies(ctx context.Context, scope store.ProjectScope, jobID string, limit int) ([]domain.JobDependency, error) {
	key := jobDepsCacheKey{JobID: jobID, Limit: limit}
	loader := s.jobDependencyLoader(scope)
	if s.jobDependencyCache == nil || !jobDependencyCacheableLimit(limit) {
		loaded, err := loader(ctx, key)
		return loaded.Value, err
	}
	return s.jobDependencyCache.List(ctx, key, loader)
}

func (s *Server) refreshJobDependencyCacheAfterMutation(ctx context.Context, scope store.ProjectScope, jobID string) {
	if s.jobDependencyCache == nil {
		return
	}
	s.jobDependencyCache.RefreshJob(ctx, jobID, s.jobDependencyLoader(scope))
}

func (s *Server) jobDependencyListVersion(ctx context.Context, scope store.ProjectScope, jobID string, deps []domain.JobDependency) (int64, error) {
	version := jobDependenciesCacheVersion(deps)
	if version > 0 {
		return version, nil
	}
	return s.jobDependencyStore().GetJobDependencyListVersionScoped(ctx, scope, jobID)
}

type DeleteJobDependencyInput struct {
	JobID string `path:"job_id"`
	DepID string `path:"job_dependency_id"`
}

func (s *Server) handleDeleteJobDependency(ctx context.Context, input *DeleteJobDependencyInput) (*struct{}, error) {
	job, err := s.ownedJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}
	scope, err := requestScopeIn(ctx, job.ProjectID)
	if err != nil {
		return nil, err
	}
	dep, err := s.jobDependencyStore().GetJobDependency(ctx, scope, input.DepID)
	if err != nil {
		if errors.Is(err, store.ErrJobDependencyNotFound) {
			return nil, huma.Error404NotFound("job dependency not found")
		}
		return nil, internalError("failed to get job dependency", err)
	}
	if dep.JobID != input.JobID {
		return nil, huma.Error404NotFound("job dependency not found")
	}
	if err := s.jobDependencyStore().DeleteJobDependency(ctx, scope, input.DepID); err != nil {
		if errors.Is(err, store.ErrJobDependencyNotFound) {
			return nil, huma.Error404NotFound("job dependency not found")
		}
		return nil, internalError("failed to delete job dependency", err)
	}
	cacheScope, err := requestProjectScope(job.ProjectID)
	if err != nil {
		return nil, err
	}
	s.refreshJobDependencyCacheAfterMutation(ctx, cacheScope, input.JobID)
	s.emitAuditEvent(ctx, domain.AuditActionJobDependencyDeleted, "job_dependency", input.DepID, map[string]any{
		fieldJobID:          input.JobID,
		fieldDependsOnJobID: dep.DependsOnJobID,
	})
	return noBody[struct{}]()
}

func isValidDependencyCondition(condition string) bool {
	switch condition {
	case wordCompleted, wordFailed, "any":
		return true
	default:
		return false
	}
}
