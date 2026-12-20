package rest

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// jobVersionReader is the part of the store that reads a job as one of its
// versions had it.
type jobVersionReader interface {
	GetJobAtVersion(ctx context.Context, jobID string, version int) (*domain.Job, error)
}

var _ jobVersionReader = (*store.Queries)(nil)

// jobAtVersion returns a job the caller may reach as it was at one of its versions.
func (s *Server) jobAtVersion(ctx context.Context, job *domain.Job, version int) (*domain.Job, error) {
	reader, ok := s.store.(jobVersionReader)
	if !ok {
		return nil, huma.Error500InternalServerError("failed to read job version")
	}
	versioned, err := reader.GetJobAtVersion(ctx, job.ID, version)
	if errors.Is(err, store.ErrJobVersionNotFound) {
		return nil, huma.Error404NotFound("job version not found")
	}
	if err != nil {
		return nil, internalError("failed to read job version", err)
	}
	return versioned, nil
}

// pinJobVersion returns the job a run of version is built from: the version's
// definition under the current job's switches, so an old version cannot start a
// run of a job that is disabled or paused now. Zero means the current version. A
// version that calls another endpoint is held to requireSecretsWriteToRunVersion.
func (s *Server) pinJobVersion(ctx context.Context, job *domain.Job, version int) (*domain.Job, error) {
	if version == 0 || version == job.Version {
		return job, nil
	}
	versioned, err := s.jobAtVersion(ctx, job, version)
	if err != nil {
		return nil, err
	}
	if err := s.requireSecretsWriteToRunVersion(ctx, job, versioned); err != nil {
		return nil, err
	}

	pinned := *job
	pinned.Version, pinned.VersionID = versioned.Version, versioned.VersionID
	pinned.PayloadSchema = versioned.PayloadSchema
	pinned.MaxAttempts, pinned.TimeoutSecs = versioned.MaxAttempts, versioned.TimeoutSecs
	pinned.RunTimeoutSecs, pinned.RunTTLSecs = versioned.RunTimeoutSecs, versioned.RunTTLSecs
	pinned.ExecutionMode, pinned.Queue = versioned.ExecutionMode, versioned.Queue
	pinned.Tags, pinned.DefaultRunMetadata = versioned.Tags, versioned.DefaultRunMetadata
	return &pinned, nil
}

// pinTriggerVersion applies the version a trigger names. A debounced or batched
// job creates its run later, on the version current then, so it takes none.
func (s *Server) pinTriggerVersion(ctx context.Context, job *domain.Job, version int) (*domain.Job, error) {
	if version != 0 && (job.DebounceWindowSecs > 0 || job.BatchWindowSecs > 0) {
		return nil, huma.Error400BadRequest("version cannot be named on a debounced or batched job")
	}
	return s.pinJobVersion(ctx, job, version)
}
