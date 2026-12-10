package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

const maxBatchSize = 50

type BatchCreateJobsRequest struct {
	Jobs []CreateJobRequest `json:"jobs"`
}

type BatchCreateJobsResponse struct {
	Created []domain.Job `json:"created"`
	Errors  []BatchError `json:"errors,omitempty"`
}

type BatchError struct {
	Index   int    `json:"index"`
	Message string `json:"message"`
}

type BatchJobIDsRequest struct {
	IDs []string `json:"ids"`
}

type BatchUpdateResult struct {
	Updated int64 `json:"updated"`
}

type BatchCreateJobsInput struct {
	Body BatchCreateJobsRequest
}

type BatchCreateJobsOutput struct {
	Body BatchCreateJobsResponse
}

func (s *Server) handleBatchCreateJobs(ctx context.Context, input *BatchCreateJobsInput) (*BatchCreateJobsOutput, error) {
	req := input.Body

	if len(req.Jobs) == 0 {
		return nil, huma.Error400BadRequest("jobs array is required and must not be empty")
	}
	if len(req.Jobs) > maxBatchSize {
		return nil, huma.Error400BadRequest(fmt.Sprintf("too many jobs in batch (max %d)", maxBatchSize))
	}

	// Without a request transaction each item commits on its own and holds
	// nothing for the next one.
	if tx, ok := store.TxFromContext(ctx); ok {
		if err := store.LockJobBatchCreate(ctx, tx, projectIDFromContext(ctx)); err != nil {
			return nil, internalError("failed to create jobs", err)
		}
	}

	var resp BatchCreateJobsResponse
	for i, jobReq := range req.Jobs {
		// A statement the database refuses aborts the transaction it ran on, so
		// each item has a savepoint of its own: one refused item leaves the
		// others to be created.
		var job *domain.Job
		err := s.withTriggerTx(ctx, nil, func(itemCtx context.Context, _ store.DBTX) error {
			var err error
			job, err = s.createJob(itemCtx, jobReq)
			return err
		})
		if err != nil {
			message, serverFault := itemFailure(ctx, "batch job create", err, "index", i)
			if serverFault {
				// A retry with the same key must try the item again.
				forgetIdempotentResult(ctx)
			}
			resp.Errors = append(resp.Errors, BatchError{Index: i, Message: message})
			continue
		}

		resp.Created = append(resp.Created, *job)
	}

	if len(resp.Created) == 0 && len(resp.Errors) > 0 {
		return nil, &rawStatusError{status: http.StatusBadRequest, body: resp}
	}

	if len(resp.Created) > 0 {
		ids := make([]string, 0, len(resp.Created))
		for i := range resp.Created {
			ids = append(ids, resp.Created[i].ID)
		}
		s.emitAuditEvent(ctx, domain.AuditActionJobBatchCreated, "job", "", map[string]any{
			"count":   len(ids),
			"job_ids": ids,
			"errors":  len(resp.Errors),
		})
	}

	return &BatchCreateJobsOutput{Body: resp}, nil
}

// BatchEnableJobsInput is the typed input for batch enabling jobs.
type BatchEnableJobsInput struct {
	Body BatchJobIDsRequest
}

// BatchUpdateResultOutput is the typed output for batch update operations.
type BatchUpdateResultOutput struct {
	Body BatchUpdateResult
}

func (s *Server) handleBatchEnableJobs(ctx context.Context, input *BatchEnableJobsInput) (*BatchUpdateResultOutput, error) {
	req := input.Body

	if len(req.IDs) == 0 {
		return nil, huma.Error400BadRequest("ids array is required and must not be empty")
	}
	if len(req.IDs) > maxBatchSize {
		return nil, huma.Error400BadRequest(fmt.Sprintf("too many ids in batch (max %d)", maxBatchSize))
	}
	if err := s.checkIDList(req.IDs); err != nil {
		return nil, err
	}

	projectID := projectIDFromContext(ctx)
	if projectID == "" && !isInternalCaller(ctx) {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	if projectID == "" && isInternalCaller(ctx) {
		s.emitInternalSecretBypassAudit(ctx, "batch_enable_jobs.project_match", "handleBatchEnableJobs", "job", "")
	}

	ids, err := s.filterBatchJobIDsForCaller(ctx, req.IDs)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return &BatchUpdateResultOutput{Body: BatchUpdateResult{Updated: 0}}, nil
	}

	updated, err := s.setJobsEnabled(ctx, ids, true)
	if err != nil {
		return nil, internalError("failed to enable jobs", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionJobBatchEnabled, "job", "", map[string]any{
		"count":   updated,
		"job_ids": ids,
	})

	return &BatchUpdateResultOutput{Body: BatchUpdateResult{Updated: updated}}, nil
}

// BatchDisableJobsInput is the typed input for batch disabling jobs.
type BatchDisableJobsInput struct {
	Body BatchJobIDsRequest
}

func (s *Server) handleBatchDisableJobs(ctx context.Context, input *BatchDisableJobsInput) (*BatchUpdateResultOutput, error) {
	req := input.Body

	if len(req.IDs) == 0 {
		return nil, huma.Error400BadRequest("ids array is required and must not be empty")
	}
	if len(req.IDs) > maxBatchSize {
		return nil, huma.Error400BadRequest(fmt.Sprintf("too many ids in batch (max %d)", maxBatchSize))
	}
	if err := s.checkIDList(req.IDs); err != nil {
		return nil, err
	}

	projectID := projectIDFromContext(ctx)
	if projectID == "" && !isInternalCaller(ctx) {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	if projectID == "" && isInternalCaller(ctx) {
		s.emitInternalSecretBypassAudit(ctx, "batch_disable_jobs.project_match", "handleBatchDisableJobs", "job", "")
	}

	ids, err := s.filterBatchJobIDsForCaller(ctx, req.IDs)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return &BatchUpdateResultOutput{Body: BatchUpdateResult{Updated: 0}}, nil
	}

	updated, err := s.setJobsEnabled(ctx, ids, false)
	if err != nil {
		return nil, internalError("failed to disable jobs", err)
	}

	s.emitAuditEvent(ctx, domain.AuditActionJobBatchDisabled, "job", "", map[string]any{
		"count":   updated,
		"job_ids": ids,
	})

	return &BatchUpdateResultOutput{Body: BatchUpdateResult{Updated: updated}}, nil
}

// setJobsEnabled enables or disables the jobs the caller may touch, one
// statement for each project. A caller with a project writes only there. An
// internal caller with none may name jobs of several projects.
func (s *Server) setJobsEnabled(ctx context.Context, ids []string, enabled bool) (int64, error) {
	byProject := map[string][]string{}
	if projectID := projectIDFromContext(ctx); projectID != "" {
		byProject[projectID] = ids
	} else {
		for _, id := range ids {
			job, err := s.tenantJob(ctx, id)
			if errors.Is(err, store.ErrJobNotFound) {
				continue
			}
			if err != nil {
				return 0, fmt.Errorf("get job: %w", err)
			}
			byProject[job.ProjectID] = append(byProject[job.ProjectID], id)
		}
	}

	var updated int64
	for projectID, projectJobs := range byProject {
		scope, err := requestScopeIn(ctx, projectID)
		if err != nil {
			return 0, err
		}
		changed, err := s.store.BatchUpdateJobsEnabled(ctx, scope, projectJobs, enabled)
		if err != nil {
			return 0, fmt.Errorf("set jobs enabled: %w", err)
		}
		updated += changed
	}
	return updated, nil
}

func (s *Server) filterBatchJobIDsForCaller(ctx context.Context, ids []string) ([]string, error) {
	if projectIDFromContext(ctx) == "" || environmentIDFromContext(ctx) == "" {
		return ids, nil
	}
	filtered := make([]string, 0, len(ids))
	for _, id := range ids {
		job, err := s.tenantJob(ctx, id)
		if err != nil {
			if errors.Is(err, store.ErrJobNotFound) {
				continue
			}
			return nil, internalError("failed to get job", err)
		}
		if err := requireProjectMatch(ctx, job.ProjectID); err != nil {
			continue
		}
		if err := requireEnvironmentMatch(ctx, job.EnvironmentID); err != nil {
			continue
		}
		filtered = append(filtered, id)
	}
	return filtered, nil
}
