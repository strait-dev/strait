package rest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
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

// BatchCreateJobsResponse has one result for each job of the request, in its order.
type BatchCreateJobsResponse struct {
	Results []BulkJobResult `json:"results"`
}

// BulkJobResult is a job that was made, or why it was not.
type BulkJobResult struct {
	Index int            `json:"index" doc:"The place of the job in the request, from 0"`
	Job   *Job           `json:"job,omitempty"`
	Error *BulkItemError `json:"error,omitempty"`
}

type BatchJobIDsRequest struct {
	IDs []string `json:"job_ids" doc:"Jobs, at most 50"`
}

// BatchUpdateResult has one result for each id of the request, in its order.
type BatchUpdateResult struct {
	Results []BulkIDResult `json:"results"`
}

// BulkIDResult is what a bulk request did with one id. It worked when there is no error.
type BulkIDResult struct {
	ID    string         `json:"id"`
	Error *BulkItemError `json:"error,omitempty"`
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
		jobs:     make([]*domain.Job, len(req.Jobs)),
		failures: make([]*itemFailure, len(req.Jobs)),
	}
	jobs, failures := batch.jobs, batch.failures
	for i := range req.Jobs {
		req.Jobs[i].ProjectID = cmp.Or(req.Jobs[i].ProjectID, projectIDFromContext(ctx))
		failures[i] = s.runItem(ctx, "batch job create", func(itemCtx context.Context) error {
			var err error
			jobs[i], err = s.prepareJob(itemCtx, req.Jobs[i])
			return err
		}, "index", i)
	}
	if err := s.storeBatch(ctx, batch); err != nil {
		return nil, err
	}

	resp := BatchCreateJobsResponse{Results: make([]BulkJobResult, len(jobs))}
	var created []*domain.Job
	serverFailedAll := true
	for i, failure := range failures {
		resp.Results[i] = BulkJobResult{Index: i, Error: failure.answer()}
		if failure != nil {
			serverFailedAll = serverFailedAll && failure.status >= http.StatusInternalServerError
			continue
		}
		serverFailedAll = false
		s.enqueueJobMetadata(jobs[i])
		resp.Results[i].Job = redactedJob(jobs[i])
		created = append(created, jobs[i])
	}
	// The whole request is worth sending again only when the server failed every item.
	if serverFailedAll {
		return nil, &rawStatusError{status: http.StatusServiceUnavailable, body: resp}
	}
	s.auditBatchCreate(ctx, created, len(jobs)-len(created))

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
func (s *Server) auditBatchCreate(ctx context.Context, created []*domain.Job, failed int) {
	byProject := lo.PartitionBy(created, func(job *domain.Job) string { return job.ProjectID })
	for _, jobs := range byProject {
		ids := lo.Map(jobs, func(job *domain.Job, _ int) string { return job.ID })
		s.emitAuditEvent(auditContextWithProject(ctx, jobs[0].ProjectID), domain.AuditActionJobBatchCreated, fieldJob, "", map[string]any{
			fieldCount:  len(ids),
			fieldJobIDs: ids,
			"errors":    failed,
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
	return s.switchJobs(ctx, input.Body.IDs, jobSwitch{
		enabled: true,
		bypass:  "batch_enable_jobs.project_match",
		handler: "handleBatchEnableJobs",
		failure: "failed to enable jobs",
		action:  domain.AuditActionJobBatchEnabled,
	})
}

// BatchDisableJobsInput is the typed input for batch disabling jobs.
type BatchDisableJobsInput struct {
	Body BatchJobIDsRequest
}

func (s *Server) handleBatchDisableJobs(ctx context.Context, input *BatchDisableJobsInput) (*BatchUpdateResultOutput, error) {
	return s.switchJobs(ctx, input.Body.IDs, jobSwitch{
		enabled: false,
		bypass:  "batch_disable_jobs.project_match",
		handler: "handleBatchDisableJobs",
		failure: "failed to disable jobs",
		action:  domain.AuditActionJobBatchDisabled,
	})
}

// jobSwitch is one direction of a batch enable or disable: the state it writes
// and the names its audit entries and failures carry.
type jobSwitch struct {
	enabled bool
	bypass  string
	handler string
	failure string
	action  string
}

func (s *Server) switchJobs(ctx context.Context, requested []string, to jobSwitch) (*BatchUpdateResultOutput, error) {
	if len(requested) == 0 {
		return nil, huma.Error400BadRequest("job_ids is required and must not be empty")
	}
	if len(requested) > maxBatchSize {
		return nil, huma.Error400BadRequest(fmt.Sprintf("too many ids in batch (max %d)", maxBatchSize))
	}

	projectID := projectIDFromContext(ctx)
	if projectID == "" && !isInternalCaller(ctx) {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	if projectID == "" && isInternalCaller(ctx) {
		s.emitInternalSecretBypassAudit(ctx, to.bypass, to.handler, fieldJob, "")
	}

	byProject, results, err := s.jobsToSwitch(ctx, requested)
	if err != nil {
		return nil, err
	}
	found := slices.Concat(slices.Collect(maps.Values(byProject))...)
	if len(found) == 0 {
		return &BatchUpdateResultOutput{Body: BatchUpdateResult{Results: results}}, nil
	}

	updated, err := s.setJobsEnabled(ctx, byProject, to.enabled)
	if err != nil {
		return nil, internalError(to.failure, err)
	}
	slices.Sort(found)
	s.emitAuditEvent(ctx, to.action, fieldJob, "", map[string]any{
		fieldCount:  updated,
		fieldJobIDs: found,
	})
	return &BatchUpdateResultOutput{Body: BatchUpdateResult{Results: results}}, nil
}

// jobsToSwitch finds the jobs that the caller may touch, by project, and the result of each id of the request. An
// internal caller with no project may name jobs of several projects.
func (s *Server) jobsToSwitch(ctx context.Context, requested []string) (map[string][]string, []BulkIDResult, error) {
	byProject := map[string][]string{}
	results := make([]BulkIDResult, len(requested))
	for i, id := range requested {
		results[i].ID = id
		job, err := s.findJob(ctx, id)
		if errors.Is(err, store.ErrJobNotFound) {
			results[i].Error = &BulkItemError{Code: ErrorCodeNotFound, Message: messageJobNotFound}
			continue
		}
		if err != nil {
			return nil, nil, internalError("failed to get job", err)
		}
		if !slices.Contains(byProject[job.ProjectID], id) {
			byProject[job.ProjectID] = append(byProject[job.ProjectID], id)
		}
	}
	return byProject, results, nil
}

// setJobsEnabled enables or disables jobs, one statement for each project.
func (s *Server) setJobsEnabled(ctx context.Context, byProject map[string][]string, enabled bool) (int64, error) {
	var updated int64
	for _, projectID := range slices.Sorted(maps.Keys(byProject)) {
		scope, err := requestScopeIn(ctx, projectID)
		if err != nil {
			return 0, err
		}
		changed, err := s.jobStore().BatchUpdateJobsEnabled(ctx, scope, byProject[projectID], enabled)
		if err != nil {
			return 0, fmt.Errorf("set jobs enabled: %w", err)
		}
		updated += changed
	}
	return updated, nil
}
