package api

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// GetJobInput is the typed input for getting a single job.
type GetJobInput struct {
	JobID string `path:"jobID"`
}

// GetJobOutput is the typed output for getting a single job.
type GetJobOutput struct {
	Body *domain.Job
}

func (s *Server) handleGetJob(ctx context.Context, input *GetJobInput) (*GetJobOutput, error) {
	job, err := s.tenantJob(ctx, input.JobID)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return nil, huma.Error404NotFound("job not found")
		}
		return nil, internalError("failed to get job", err)
	}
	if job == nil {
		return nil, huma.Error404NotFound("job not found")
	}

	if err := requireProjectMatch(ctx, job.ProjectID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}
	if err := requireEnvironmentMatch(ctx, job.EnvironmentID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}

	return &GetJobOutput{Body: job}, nil
}

// ListJobsInput is the typed input for listing jobs.
type ListJobsInput struct {
	Slug     string `query:"slug"`
	TagKey   string `query:"tag_key"`
	TagValue string `query:"tag_value"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}

// ListJobsOutput is the typed output for listing jobs.
type ListJobsOutput struct {
	Body PaginatedResponse
}

func (s *Server) handleListJobs(ctx context.Context, input *ListJobsInput) (*ListJobsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if input.TagValue != "" && input.TagKey == "" {
		return nil, huma.Error400BadRequest("tag_key is required when tag_value is provided")
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}

	if input.Slug != "" {
		return s.listJobsBySlug(ctx, scope, input.Slug, limit)
	}

	var (
		jobs    []domain.Job
		listErr error
	)
	if input.TagKey != "" {
		jobs, listErr = s.store.ListJobsByTag(ctx, scope, input.TagKey, input.TagValue, limit+1, cursor)
	} else {
		jobs, listErr = s.store.ListJobs(ctx, scope, limit+1, cursor)
	}
	if listErr != nil {
		return nil, internalError("failed to list jobs", listErr)
	}

	return &ListJobsOutput{Body: paginatedResult(jobs, limit, func(j domain.Job) string {
		return rowCursor(j.CreatedAt, j.ID)
	})}, nil
}

// listJobsBySlug answers ?slug= with a page of one job, or none.
func (s *Server) listJobsBySlug(ctx context.Context, scope store.TenantScope, slug string, limit int) (*ListJobsOutput, error) {
	found := []domain.Job{}
	job, err := s.store.GetJobBySlug(ctx, scope, slug)
	switch {
	case errors.Is(err, store.ErrJobNotFound):
	case err != nil:
		return nil, internalError("failed to look up job by slug", err)
	default:
		found = append(found, *job)
	}
	return &ListJobsOutput{Body: paginatedResult(found, limit, func(j domain.Job) string {
		return rowCursor(j.CreatedAt, j.ID)
	})}, nil
}

// callerJob reads a job the caller can reach: one of its project and
// environment.
func (s *Server) callerJob(ctx context.Context, jobID string) (*domain.Job, error) {
	job, err := s.tenantJob(ctx, jobID)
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
	return job, nil
}
