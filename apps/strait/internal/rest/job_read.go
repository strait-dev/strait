package rest

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// GetJobInput is the typed input for getting a single job.
type GetJobInput struct {
	JobID string `path:"job_id"`
}

// GetJobOutput is the typed output for getting a single job.
type GetJobOutput struct {
	Body *Job
}

func (s *Server) handleGetJob(ctx context.Context, input *GetJobInput) (*GetJobOutput, error) {
	job, err := s.ownedJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}

	return &GetJobOutput{Body: redactedJob(job)}, nil
}

// ListJobsInput is the typed input for listing jobs.
type ListJobsInput struct {
	Slug     string `query:"slug"`
	TagKey   string `query:"tag_key"`
	GroupID  string `query:"job_group_id" doc:"Only the jobs of one group"`
	TagValue string `query:"tag_value"`
	Limit    string `query:"limit"`
	Cursor   string `query:"cursor"`
}

// ListJobsOutput is the typed output for listing jobs.
type ListJobsOutput struct {
	Body Page[Job]
}

func (s *Server) handleListJobs(ctx context.Context, input *ListJobsInput) (*ListJobsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if err := checkJobFilters(input); err != nil {
		return nil, err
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
	switch {
	case input.GroupID != "":
		return s.listJobsByGroup(ctx, input.GroupID, limit, cursor)
	case input.TagKey != "":
		jobs, listErr = s.jobStore().ListJobsByTag(ctx, scope, input.TagKey, input.TagValue, limit+1, cursor)
	default:
		jobs, listErr = s.jobStore().ListJobs(ctx, scope, limit+1, cursor)
	}
	if listErr != nil {
		return nil, internalError("failed to list jobs", listErr)
	}

	return &ListJobsOutput{Body: paginatedResult(redactedJobs(jobs), limit, func(j Job) string {
		return rowCursor(j.CreatedAt, j.ID)
	})}, nil
}

// checkJobFilters refuses filters that name no list together.
func checkJobFilters(input *ListJobsInput) error {
	if input.TagValue != "" && input.TagKey == "" {
		return huma.Error400BadRequest("tag_key is required when tag_value is provided")
	}
	if input.GroupID != "" && input.TagKey != "" {
		return huma.Error400BadRequest("send job_group_id or tag_key, not both")
	}
	return nil
}

// listJobsBySlug answers ?slug= with a page of one job, or none.
func (s *Server) listJobsBySlug(ctx context.Context, scope store.TenantScope, slug string, limit int) (*ListJobsOutput, error) {
	found := []domain.Job{}
	job, err := s.jobStore().GetJobBySlug(ctx, scope, slug)
	switch {
	case errors.Is(err, store.ErrJobNotFound):
	case err != nil:
		return nil, internalError("failed to look up job by slug", err)
	default:
		found = append(found, *job)
	}
	return &ListJobsOutput{Body: paginatedResult(redactedJobs(found), limit, func(j Job) string {
		return rowCursor(j.CreatedAt, j.ID)
	})}, nil
}
