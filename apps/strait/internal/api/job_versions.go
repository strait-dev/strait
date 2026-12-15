package api

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type ListJobVersionsInput struct {
	JobID  string `path:"jobID"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}
type ListJobVersionsOutput struct{ Body PaginatedResponse }

func (s *Server) handleListJobVersions(ctx context.Context, input *ListJobVersionsInput) (*ListJobVersionsOutput, error) {
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	job, err := s.ownedJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}
	scope, err := requestScopeIn(ctx, job.ProjectID)
	if err != nil {
		return nil, err
	}
	versions, err := s.jobStore().ListJobVersionsByJob(ctx, scope, input.JobID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list job versions", err)
	}
	return &ListJobVersionsOutput{Body: paginatedResult(redactedJobVersions(versions), limit, func(v domain.JobVersion) string { return rowCursor(v.CreatedAt, v.ID) })}, nil
}

type GetJobVersionInput struct {
	JobID     string `path:"jobID"`
	VersionID string `path:"versionID"`
}
type GetJobVersionOutput struct{ Body *domain.JobVersion }

func (s *Server) handleGetJobVersion(ctx context.Context, input *GetJobVersionInput) (*GetJobVersionOutput, error) {
	job, err := s.findJob(ctx, input.JobID)
	if err != nil {
		return nil, lookupError(err, store.ErrJobNotFound, "version not found", "failed to get job")
	}
	scope, err := requestScopeIn(ctx, job.ProjectID)
	if err != nil {
		return nil, err
	}
	version, err := s.jobStore().GetJobVersionByVersionID(ctx, scope, input.JobID, input.VersionID)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return nil, huma.Error404NotFound("version not found")
		}
		return nil, internalError("failed to get job version", err)
	}
	return &GetJobVersionOutput{Body: redactedJobVersion(version)}, nil
}
