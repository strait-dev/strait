package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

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

	// Every item is checked before the first is stored, so no slug is held while
	// the endpoints of another item are looked up.
	batch := jobBatch{
		items:    req.Jobs,
		inBatch:  slugsOfBatch(ctx, req.Jobs),
		jobs:     make([]*domain.Job, len(req.Jobs)),
		failures: make([]*itemFailure, len(req.Jobs)),
	}
	jobs, failures := batch.jobs, batch.failures
	for i := range req.Jobs {
		failures[i] = s.runItem(ctx, "batch job create", func(itemCtx context.Context) error {
			var err error
			jobs[i], err = s.prepareJob(itemCtx, req.Jobs[i], batch.inBatch)
			return err
		}, "index", i)
	}
	if err := s.storeBatch(ctx, batch); err != nil {
		return nil, err
	}

	var resp BatchCreateJobsResponse
	// A batch with nothing created is the caller's to fix when any item was
	// refused, and worth sending again when the server failed them all.
	status := http.StatusServiceUnavailable
	for i, failure := range failures {
		if failure == nil {
			s.enqueueJobMetadata(jobs[i])
			resp.Created = append(resp.Created, *jobs[i])
			continue
		}
		if failure.status < http.StatusInternalServerError {
			status = http.StatusBadRequest
		}
		resp.Errors = append(resp.Errors, BatchError{Index: i, Message: failure.message})
	}
	if len(resp.Created) == 0 {
		return nil, &rawStatusError{status: status, body: resp}
	}
	s.auditBatchCreate(ctx, resp)

	return &BatchCreateJobsOutput{Body: resp}, nil
}

// batchInsertOrder is the order the prepared jobs of a batch are inserted in. A
// batch holds each slug it inserted until it commits, and an insert of a held
// slug waits for the holder, so every batch inserts in one order of (project,
// slug) and no two wait for each other (specs/batch-create).
func batchInsertOrder(jobs []*domain.Job, failures []*itemFailure) []int {
	order := make([]int, 0, len(jobs))
	for i := range jobs {
		if failures[i] == nil {
			order = append(order, i)
		}
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return cmp.Or(
			strings.Compare(jobs[a].ProjectID, jobs[b].ProjectID),
			strings.Compare(jobs[a].Slug, jobs[b].Slug),
		)
	})
	return order
}

// auditBatchCreate writes one entry in each project the batch created jobs in:
// an internal caller that names no project may create in several.
func (s *Server) auditBatchCreate(ctx context.Context, resp BatchCreateJobsResponse) {
	byProject := lo.PartitionBy(resp.Created, func(job domain.Job) string { return job.ProjectID })
	for _, jobs := range byProject {
		ids := lo.Map(jobs, func(job domain.Job, _ int) string { return job.ID })
		s.emitAuditEvent(auditContextWithProject(ctx, jobs[0].ProjectID), domain.AuditActionJobBatchCreated, "job", "", map[string]any{
			"count":   len(ids),
			"job_ids": ids,
			"errors":  len(resp.Errors),
		})
	}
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
