package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerJobs(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/jobs"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/jobs/{job_id}"})

	Add(t, Op[CreateJobInput, CreateJobOutput]{
		ID: "create-job", Method: http.MethodPost, Path: "/v2/jobs",
		Summary: "Create a job", Tag: tagJobs,
		Description: "Creates a new job with the specified endpoint and configuration.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite), Idempotent: true, Limit: PerMinute(jobCreateRateLimit),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateJob,
	})

	Add(t, Op[ListJobsInput, ListJobsOutput]{
		ID: "list-jobs", Method: http.MethodGet, Path: "/v2/jobs",
		Summary: "List jobs", Tag: tagJobs,
		Description: "Returns a paginated list of jobs in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListJobs,
	})

	Add(t, Op[BatchCreateJobsInput, BatchCreateJobsOutput]{
		ID: "bulk-create-jobs", Method: http.MethodPost, Path: "/v2/jobs/bulk-create",
		Summary: "Batch create jobs", Tag: tagJobs,
		Description: "Creates multiple jobs in a single request.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite), Idempotent: true, Limit: PerMinute(10),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleBatchCreateJobs,
	})

	Add(t, Op[BatchEnableJobsInput, BatchUpdateResultOutput]{
		ID: "bulk-enable-jobs", Method: http.MethodPost, Path: "/v2/jobs/bulk-enable",
		Summary: "Batch enable jobs", Tag: tagJobs,
		Description: "Enables multiple jobs in a single request.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleBatchEnableJobs,
	})

	Add(t, Op[BatchDisableJobsInput, BatchUpdateResultOutput]{
		ID: "bulk-disable-jobs", Method: http.MethodPost, Path: "/v2/jobs/bulk-disable",
		Summary: "Batch disable jobs", Tag: tagJobs,
		Description: "Disables multiple jobs in a single request.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleBatchDisableJobs,
	})

	Add(t, Op[GetJobInput, GetJobOutput]{
		ID: "get-job", Method: http.MethodGet, Path: "/v2/jobs/{job_id}",
		Summary: "Get a job", Tag: tagJobs,
		Description: "Returns details of a specific job.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetJob,
	})

	Add(t, Op[UpdateJobInput, UpdateJobOutput]{
		ID: "update-job", Method: http.MethodPatch, Path: "/v2/jobs/{job_id}",
		Summary: "Update a job", Tag: tagJobs,
		Description: "Updates an existing job's configuration.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleUpdateJob,
	})

	Add(t, Op[DeleteJobInput, struct{}]{
		ID: "delete-job", Method: http.MethodDelete, Path: "/v2/jobs/{job_id}",
		Summary: "Delete a job", Tag: tagJobs,
		Description: "Permanently deletes a job and all its associated data.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleDeleteJob,
	})

	Add(t, Op[TriggerJobInput, TriggerJobOutput]{
		ID: "trigger-job", Method: http.MethodPost, Path: "/v2/jobs/{job_id}/trigger",
		Summary: "Trigger a job", Tag: tagJobs,
		Description: "Triggers immediate execution of a job. With object storage, a payload over 256 KB and up to 10 MB is stored as a large value and the run holds payload_ref; a larger one answers 413.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsTrigger), Idempotent: true, Limit: LimitTrigger,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodePayloadTooLarge, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleTriggerJob,
	})

	Add(t, Op[BulkTriggerJobInput, BulkTriggerJobOutput]{
		ID: "bulk-trigger-job", Method: http.MethodPost, Path: "/v2/jobs/{job_id}/bulk-trigger",
		Summary: "Bulk trigger a job", Tag: tagJobs,
		Description: "Triggers multiple executions of a job with different payloads, at most 500 in one request unless the server sets another limit with MAX_BULK_TRIGGER_ITEMS; more answer 400. With object storage, each payload over 256 KB is stored as a large value. The whole request keeps the size limit of every request, 1 MB by default.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsTrigger), Limit: LimitBulkTrigger,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodePayloadTooLarge, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleBulkTriggerJob,
	})

	Add(t, Op[CreateJobDependencyInput, CreateJobDependencyOutput]{
		ID: "create-job-dependency", Method: http.MethodPost, Path: "/v2/jobs/{job_id}/dependencies",
		Summary: "Create a job dependency", Tag: tagJobs,
		Description: "Creates a dependency relationship between two jobs.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateJobDependency,
	})

	Add(t, Op[ListJobDependenciesInput, ListJobDependenciesOutput]{
		ID: "list-job-dependencies", Method: http.MethodGet, Path: "/v2/jobs/{job_id}/dependencies",
		Summary: "List job dependencies", Tag: tagJobs,
		Description: "Returns all dependencies for a specific job.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListJobDependencies,
	})

	Add(t, Op[DeleteJobDependencyInput, struct{}]{
		ID: "delete-job-dependency", Method: http.MethodDelete, Path: "/v2/jobs/{job_id}/dependencies/{job_dependency_id}",
		Summary: "Delete a job dependency", Tag: tagJobs,
		Description: "Removes a dependency relationship between two jobs.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteJobDependency,
	})

	Add(t, Op[ListJobVersionsInput, ListJobVersionsOutput]{
		ID: "list-job-versions", Method: http.MethodGet, Path: "/v2/jobs/{job_id}/versions",
		Summary: "List job versions", Tag: tagJobs,
		Description: "Returns all versions of a job definition showing configuration history.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListJobVersions,
	})

	Add(t, Op[GetJobVersionInput, GetJobVersionOutput]{
		ID: "get-job-version", Method: http.MethodGet, Path: "/v2/jobs/{job_id}/versions/{job_version_id}",
		Summary: "Get a job version", Tag: tagJobs,
		Description: "Returns details of a specific job version.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetJobVersion,
	})

	Add(t, Op[CloneJobInput, CloneJobOutput]{
		ID: "clone-job", Method: http.MethodPost, Path: "/v2/jobs/{job_id}/clone",
		Summary: "Clone a job", Tag: tagJobs,
		Description: "Creates a copy of an existing job with a new name.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleCloneJob,
	})

	Add(t, Op[GetJobHealthInput, GetJobHealthOutput]{
		ID: "get-job-health", Method: http.MethodGet, Path: "/v2/jobs/{job_id}/health",
		Summary: "Get job health", Tag: tagJobs,
		Description: "Returns health metrics for a job including success rate and latency.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetJobHealth,
	})

	Add(t, Op[PauseJobInput, PauseJobOutput]{
		ID: "pause-job", Method: http.MethodPost, Path: "/v2/jobs/{job_id}/pause",
		Summary: "Pause a job", Tag: tagJobs,
		Description: "Pauses a job, preventing new runs from being dequeued while preserving queue state.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handlePauseJob,
	})

	Add(t, Op[ResumeJobInput, ResumeJobOutput]{
		ID: "resume-job", Method: http.MethodPost, Path: "/v2/jobs/{job_id}/resume",
		Summary: "Resume a job", Tag: tagJobs,
		Description: "Resumes a paused job, allowing queued runs to be dequeued immediately.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleResumeJob,
	})

	Add(t, Op[SetJobEndpointInput, SetJobEndpointOutput]{
		ID: "update-job-endpoint", Method: http.MethodPatch, Path: "/v2/jobs/{job_id}/endpoint",
		Summary: "Set job endpoint", Tag: tagJobs,
		Description: "Sets the HTTP endpoint URL for a job and generates a fresh HMAC signing secret. SSRF-safe: private/loopback addresses are rejected at registration time.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleSetJobEndpoint,
	})

	Add(t, Op[VerifyJobEndpointInput, VerifyJobEndpointOutput]{
		ID: "verify-job-endpoint", Method: http.MethodPost, Path: "/v2/jobs/{job_id}/endpoint/verify",
		Summary: "Verify job endpoint", Tag: tagJobs,
		Description: "Sends a signed HMAC test ping to the job's configured endpoint URL and returns the outcome.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite), Limit: PerMinute(10),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: s.handleVerifyJobEndpoint,
	})

	Add(t, Op[CreateJobCanaryInput, JobCanaryOutput]{
		ID: "create-job-canary", Method: http.MethodPost, Path: "/v2/jobs/{job_id}/canary",
		Summary: "Create job canary", Tag: tagCanaryDeployments,
		Description: "Splits the new runs of a job between an older version and its current one. A run lands on the same side every time for the same idempotency key.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleCreateJobCanary,
	})

	Add(t, Op[JobCanaryInput, JobCanaryOutput]{
		ID: "get-job-canary", Method: http.MethodGet, Path: "/v2/jobs/{job_id}/canary",
		Summary: "Get job canary", Tag: tagCanaryDeployments,
		Description: "Returns the newest canary of a job, running or ended.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleGetJobCanary,
	})

	Add(t, Op[UpdateJobCanaryInput, JobCanaryOutput]{
		ID: "update-job-canary", Method: http.MethodPatch, Path: "/v2/jobs/{job_id}/canary",
		Summary: "Update job canary traffic", Tag: tagCanaryDeployments,
		Description: "Moves the split of a job's running canary. At 100 percent the canary is completed.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleUpdateJobCanary,
	})

	Add(t, Op[JobCanaryInput, JobCanaryOutput]{
		ID: "rollback-job-canary", Method: http.MethodPost, Path: "/v2/jobs/{job_id}/canary/rollback",
		Summary: "Rollback job canary", Tag: tagCanaryDeployments,
		Description: "Ends a job's running canary and keeps new runs on its source version until the job is edited.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleRollbackJobCanary,
	})
}
