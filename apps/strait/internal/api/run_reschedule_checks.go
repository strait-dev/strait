package api

import (
	"context"
	"encoding/json"
	"errors"

	"strait/internal/domain"
	"strait/internal/store"
)

// scopedJobVersionReader is the part of the store that reads a job of a project as one of its
// versions had it.
type scopedJobVersionReader interface {
	GetJobAtVersionScoped(ctx context.Context, scope store.ProjectScope, jobID string, version int) (*domain.Job, error)
}

var _ scopedJobVersionReader = (*store.Queries)(nil)

// checkReschedulePayload holds a new payload of a run to what a trigger holds a payload to. A
// request without one keeps the payload the run has, which was checked when the run was made.
func (s *Server) checkReschedulePayload(ctx context.Context, run *domain.JobRun, payload json.RawMessage) error {
	if len(payload) == 0 {
		return nil
	}
	schema, err := s.payloadSchemaOfRun(ctx, run)
	if err != nil {
		return internalError("failed to read the job of the run", err)
	}
	_, _, err = readTriggerPayload(payload, &domain.Job{PayloadSchema: schema}, nil)
	return err
}

// payloadSchemaOfRun returns the payload schema of the job version the run is pinned to. A job that
// is gone has none.
func (s *Server) payloadSchemaOfRun(ctx context.Context, run *domain.JobRun) (json.RawMessage, error) {
	job, err := s.projectJob(ctx, run.JobID)
	if errors.Is(err, store.ErrJobNotFound) || (err == nil && job == nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if run.JobVersion == 0 || run.JobVersion == job.Version {
		return job.PayloadSchema, nil
	}
	reader, ok := s.store.(scopedJobVersionReader)
	if !ok {
		return nil, errors.New("the store reads no job versions")
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	versioned, err := reader.GetJobAtVersionScoped(ctx, scope, run.JobID, run.JobVersion)
	if errors.Is(err, store.ErrJobVersionNotFound) {
		return job.PayloadSchema, nil
	}
	if err != nil {
		return nil, err
	}
	return versioned.PayloadSchema, nil
}
