package api

import (
	"context"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

type CloneJobRequest struct {
	Name string `json:"name"`
	Slug string `json:"slug"`
}

// CloneJobInput is the typed input for cloning a job.
type CloneJobInput struct {
	JobID string `path:"jobID"`
	Body  CloneJobRequest
}

// CloneJobOutput is the typed output for cloning a job.
type CloneJobOutput struct {
	Body *domain.Job
}

func (s *Server) handleCloneJob(ctx context.Context, input *CloneJobInput) (*CloneJobOutput, error) {
	source, err := s.ownedJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}

	req := input.Body
	if req.Name == "" || req.Slug == "" {
		return nil, huma.Error400BadRequest("name and slug are required")
	}
	if err := validateJobName(req.Name); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if err := validateJobSlug(req.Slug); err != nil {
		return nil, fieldRefused(fieldSlug, err)
	}

	clone := copyJobDefinition(source, req.Name, req.Slug, actorFromContext(ctx))

	// The source may predate these checks and the project's minimum interval.
	if err := checkJobSchedule(clone.Cron, clone.ExecutionWindowCron, clone.Timezone); err != nil {
		return nil, err
	}
	if err := checkJobSchemas(clone.PayloadSchema, clone.ResultSchema); err != nil {
		return nil, err
	}
	if err := s.checkProjectScheduleInterval(ctx, clone.ProjectID, clone.Cron); err != nil {
		return nil, err
	}
	clone.EndpointSigningSecret, err = s.ensureEndpointSigningSecret(clone.EndpointSigningSecret)
	if err != nil {
		return nil, internalError("failed to generate signing secret", err)
	}
	if err := s.storeJob(ctx, clone, "failed to clone job"); err != nil {
		return nil, err
	}

	s.emitAuditEvent(ctx, domain.AuditActionJobCloned, fieldJob, clone.ID, map[string]any{
		"source_job_id": source.ID,
		"new_name":      clone.Name,
		"new_slug":      clone.Slug,
	})

	return &CloneJobOutput{Body: redactedJob(clone)}, nil
}

// copyJobDefinition returns a new job that does what source does. It copies the
// whole job, so a setting added to jobs is carried over without a change here,
// and then resets who the job is and what has happened to it.
func copyJobDefinition(source *domain.Job, name, slug, actor string) *domain.Job {
	job := cloneAPIJob(source)
	job.ID, job.Name, job.Slug = "", name, slug
	job.Version, job.VersionID, job.CacheVersion = 0, "", 0
	job.CreatedAt, job.UpdatedAt = time.Time{}, time.Time{}
	job.CreatedBy, job.UpdatedBy = actor, actor
	job.Enabled = true
	job.Paused, job.PausedAt, job.PauseReason = false, nil, ""
	job.Queue = normalizeJobQueueName(source.Queue)
	return job
}
