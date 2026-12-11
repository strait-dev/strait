package api

import (
	"context"
	"errors"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type BulkCancelAllRequest struct {
	JobID       string              `json:"job_id,omitempty"`
	BatchID     string              `json:"batch_id,omitempty"`
	TriggeredBy string              `json:"triggered_by,omitempty"`
	Status      domain.RunStateName `json:"status,omitempty"`
}

type BulkCancelAllInput struct {
	Body BulkCancelAllRequest
}

type BulkCancelAllOutput struct {
	Body map[string]any
}

func (s *Server) handleBulkCancelAll(ctx context.Context, input *BulkCancelAllInput) (*BulkCancelAllOutput, error) {
	req := input.Body
	projectID := projectIDFromContext(ctx)

	if !hasBulkCancelFilter(req) {
		return nil, huma.Error400BadRequest("at least one filter is required")
	}
	bound := environmentIDFromContext(ctx) != ""
	if bound && req.JobID == "" {
		return nil, huma.Error403Forbidden("environment-scoped bulk cancellation requires a job_id filter")
	}

	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	if bound {
		if err := s.requireJobOrItsRuns(ctx, scope, req.JobID); err != nil {
			return nil, err
		}
	}
	now := time.Now()
	ids, err := s.runCanceler().CancelJobRunsByFilter(ctx, scope, store.BulkCancelFilter{
		JobID: req.JobID, BatchID: req.BatchID, TriggeredBy: req.TriggeredBy, Status: req.Status,
	}, now, "canceled by user (bulk filter)")
	if err != nil {
		return nil, internalError("failed to cancel runs", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunBulkCancelledAll, "run", "", map[string]any{
		fieldProjectID:   projectID,
		wordCanceled:     len(ids),
		fieldJobID:       req.JobID,
		"batch_id":       req.BatchID,
		fieldTriggeredBy: req.TriggeredBy,
		fieldStatus:      string(req.Status),
	})

	return &BulkCancelAllOutput{Body: map[string]any{wordCanceled: len(ids), fieldRunIDs: ids}}, nil
}

// requireJobOrItsRuns admits a bound key that names a job of its environment, or
// one that has since moved away and left runs there. The cancel itself takes only
// the runs of the key's environment.
func (s *Server) requireJobOrItsRuns(ctx context.Context, scope store.TenantScope, jobID string) error {
	job, err := s.tenantJob(ctx, jobID)
	switch {
	case err == nil:
		if requireProjectMatch(ctx, job.ProjectID) == nil && requireEnvironmentMatch(ctx, job.EnvironmentID) == nil {
			return nil
		}
	case !errors.Is(err, store.ErrJobNotFound):
		return internalError("failed to get job", err)
	}
	runs, err := s.store.ListRunsByProjectScoped(ctx, scope, store.RunListFilter{JobID: &jobID, Limit: 1})
	if err != nil {
		return internalError("failed to list runs", err)
	}
	if len(runs) == 0 {
		return huma.Error404NotFound("job not found")
	}
	return nil
}

func hasBulkCancelFilter(req BulkCancelAllRequest) bool {
	return req.JobID != "" ||
		req.BatchID != "" ||
		req.TriggeredBy != "" ||
		req.Status != ""
}
