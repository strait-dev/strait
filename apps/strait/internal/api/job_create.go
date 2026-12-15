package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type CreateJobRequest struct {
	ProjectID                 string              `json:"project_id" validate:"required"`
	GroupID                   string              `json:"group_id,omitempty"`
	Name                      string              `json:"name" validate:"required,max=255"`
	Slug                      string              `json:"slug" validate:"required,max=255"`
	Description               string              `json:"description,omitempty" validate:"max=2000"`
	Cron                      string              `json:"cron,omitempty"`
	PayloadSchema             json.RawMessage     `json:"payload_schema,omitempty"`
	Tags                      map[string]string   `json:"tags,omitempty"`
	EndpointURL               string              `json:"endpoint_url,omitempty" validate:"omitempty,url"`
	EndpointSigningSecret     string              `json:"endpoint_signing_secret,omitempty" validate:"omitempty,min=16,max=4096"`
	WebhookSecret             string              `json:"webhook_secret,omitempty" validate:"omitempty,min=16,max=4096" doc:"Alias of endpoint_signing_secret used by the Go SDK. When both are set, webhook_secret wins and a warning is logged."`
	FallbackEndpointURL       string              `json:"fallback_endpoint_url,omitempty" validate:"omitempty,url"`
	MaxAttempts               int                 `json:"max_attempts,omitempty" validate:"omitempty,min=1,max=100"`
	TimeoutSecs               int                 `json:"timeout_secs,omitempty" validate:"omitempty,min=1"`
	MaxConcurrency            int                 `json:"max_concurrency,omitempty" validate:"omitempty,min=0"`
	MaxConcurrencyPerKey      int                 `json:"max_concurrency_per_key,omitempty" validate:"omitempty,min=0"`
	ExecutionWindowCron       string              `json:"execution_window_cron,omitempty"`
	Timezone                  string              `json:"timezone,omitempty"`
	RateLimitMax              int                 `json:"rate_limit_max,omitempty" validate:"omitempty,min=0"`
	RateLimitWindowSecs       int                 `json:"rate_limit_window_secs,omitempty" validate:"omitempty,min=0"`
	DedupWindowSecs           int                 `json:"dedup_window_secs,omitempty" validate:"omitempty,min=0"`
	RunTTLSecs                int                 `json:"run_ttl_secs,omitempty" validate:"omitempty,min=0"`
	RetryStrategy             string              `json:"retry_strategy,omitempty" validate:"omitempty,oneof=exponential linear fixed custom"`
	RetryDelaysSecs           []int               `json:"retry_delays_secs,omitempty"`
	RetryPolicy               *domain.RetryPolicy `json:"retry_policy,omitempty"`
	RunTimeoutSecs            int                 `json:"run_timeout_secs,omitempty" validate:"omitempty,min=0,max=2592000"`
	RetryPriorityBoost        int                 `json:"retry_priority_boost,omitempty" validate:"omitempty,min=0,max=10"`
	EnvironmentID             string              `json:"environment_id,omitempty"`
	VersionPolicy             string              `json:"version_policy,omitempty" validate:"omitempty,oneof=pin"`
	DefaultRunMetadata        map[string]string   `json:"default_run_metadata,omitempty"`
	ResultSchema              json.RawMessage     `json:"result_schema,omitempty"`
	CronOverlapPolicy         string              `json:"cron_overlap_policy,omitempty" validate:"omitempty,oneof=allow skip cancel_running"`
	DebounceWindowSecs        int                 `json:"debounce_window_secs,omitempty" validate:"omitempty,min=0" doc:"Seconds a trigger waits for a newer one with the same debounce key. At most 86400."`
	BatchWindowSecs           int                 `json:"batch_window_secs,omitempty" validate:"omitempty,min=0" doc:"Seconds triggers are collected into one batch run. At most 86400."`
	BatchMaxSize              int                 `json:"batch_max_size,omitempty" validate:"omitempty,min=0"`
	ExecutionMode             string              `json:"execution_mode,omitempty" validate:"omitempty,oneof=http worker"`
	Enabled                   *bool               `json:"enabled,omitempty"`
	QueueName                 string              `json:"queue_name,omitempty"`
	PoisonPillThreshold       *int                `json:"poison_pill_threshold,omitempty" validate:"omitempty,min=1" doc:"Consecutive identical errors before auto-quarantine to DLQ. NULL or 0 disables."`
	OnCompleteTriggerWorkflow string              `json:"on_complete_trigger_workflow,omitempty"`
	OnCompleteTriggerJob      string              `json:"on_complete_trigger_job,omitempty"`
	OnCompletePayloadMapping  json.RawMessage     `json:"on_complete_payload_mapping,omitempty"`
	OnFailureTriggerJob       string              `json:"on_failure_trigger_job,omitempty"`
	OnFailureTriggerWorkflow  string              `json:"on_failure_trigger_workflow,omitempty"`
	OnFailurePayloadMapping   json.RawMessage     `json:"on_failure_payload_mapping,omitempty"`
}

// CreateJobInput is the typed input for creating a job.
type CreateJobInput struct {
	// The handler validates the request fields directly in validateCreateJobFields,
	// so the generic reflection pass skips the body. The batch route validates
	// each item through the same check.
	Body CreateJobRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

// CreateJobOutput is the typed output for creating a job.
type CreateJobOutput struct {
	Body *domain.Job
}

func (s *Server) handleCreateJob(ctx context.Context, input *CreateJobInput) (*CreateJobOutput, error) {
	job, err := s.createJob(ctx, input.Body)
	if err != nil {
		return nil, err
	}

	s.emitAuditEvent(auditContextWithProject(ctx, job.ProjectID), domain.AuditActionJobCreated, fieldJob, job.ID, map[string]any{
		fieldName:          job.Name,
		fieldSlug:          job.Slug,
		"cron":             job.Cron,
		"execution_mode":   string(job.ExecutionMode),
		"group_id":         job.GroupID,
		fieldEnvironmentID: job.EnvironmentID,
		fieldEnabled:       job.Enabled,
	})

	return &CreateJobOutput{Body: job}, nil
}

// createJob validates, admits and stores one job. It is the one way a create
// request becomes a job: the single route runs it, and a batch runs its two
// halves. Each route writes its own audit event.
func (s *Server) createJob(ctx context.Context, req CreateJobRequest) (*domain.Job, error) { //nolint:gocritic // prepareJob applies defaults to its own copy of the request.
	job, err := s.prepareJob(ctx, req, nil)
	if err != nil {
		return nil, err
	}
	if err := s.storeJob(ctx, job, "failed to create job"); err != nil {
		return nil, err
	}
	return job, nil
}

// prepareJob validates a create request, endpoint addresses included, and
// returns the job it asks for. It stores nothing and holds no lock. inBatch names
// the jobs of the request, whose chains to each other are checked when they are
// stored.
func (s *Server) prepareJob(ctx context.Context, req CreateJobRequest, inBatch map[batchSlug]bool) (*domain.Job, error) { //nolint:gocritic // Defaults are applied to a copy, never to the caller's request.
	if err := s.validateCreateJobFields(ctx, &req); err != nil {
		return nil, err
	}

	execMode, err := s.resolveAndCheckExecMode(&req)
	if err != nil {
		return nil, err
	}

	signingSecret, err := s.resolveCreateJobSigningSecret(&req)
	if err != nil {
		return nil, internalError("failed to encrypt endpoint signing secret", err)
	}

	job := newJobFromRequest(&req, actorFromContext(ctx))
	job.ExecutionMode = execMode
	job.EndpointSigningSecret = signingSecret

	if err := s.requireChainEnvironment(ctx, withoutChainsInBatch(job, inBatch)); err != nil {
		return nil, err
	}
	return job, nil
}

// newJobFromRequest is the job a create request describes, enabled and pinned to
// its version unless the request says otherwise.
func newJobFromRequest(req *CreateJobRequest, actor string) *domain.Job {
	job := &domain.Job{
		ProjectID:           req.ProjectID,
		GroupID:             req.GroupID,
		Name:                req.Name,
		Slug:                req.Slug,
		Description:         req.Description,
		Cron:                req.Cron,
		PayloadSchema:       req.PayloadSchema,
		Tags:                req.Tags,
		EndpointURL:         req.EndpointURL,
		FallbackEndpointURL: req.FallbackEndpointURL,
		Timezone:            req.Timezone,
		EnvironmentID:       req.EnvironmentID,
		DefaultRunMetadata:  req.DefaultRunMetadata,
		ResultSchema:        req.ResultSchema,
		CronOverlapPolicy:   domain.CronOverlapPolicy(req.CronOverlapPolicy),
		Queue:               normalizeJobQueueName(req.QueueName),
		Enabled:             true,
		VersionPolicy:       domain.VersionPolicyPin,
		CreatedBy:           actor,
		UpdatedBy:           actor,
	}
	if req.Enabled != nil {
		job.Enabled = *req.Enabled
	}
	if req.VersionPolicy != "" {
		job.VersionPolicy = domain.VersionPolicy(req.VersionPolicy)
	}
	setNewJobLimits(job, req)
	setNewJobRetries(job, req)
	setNewJobChains(job, req)
	return job
}

func setNewJobLimits(job *domain.Job, req *CreateJobRequest) {
	job.MaxConcurrency = req.MaxConcurrency
	job.MaxConcurrencyPerKey = req.MaxConcurrencyPerKey
	job.ExecutionWindowCron = req.ExecutionWindowCron
	job.RateLimitMax = req.RateLimitMax
	job.RateLimitWindowSecs = req.RateLimitWindowSecs
	job.DedupWindowSecs = req.DedupWindowSecs
	job.DebounceWindowSecs = req.DebounceWindowSecs
	job.BatchWindowSecs = req.BatchWindowSecs
	job.BatchMaxSize = req.BatchMaxSize
}

func setNewJobRetries(job *domain.Job, req *CreateJobRequest) {
	job.MaxAttempts = req.MaxAttempts
	job.TimeoutSecs = req.TimeoutSecs
	job.RetryStrategy = req.RetryStrategy
	job.RetryDelaysSecs = req.RetryDelaysSecs
	job.RetryPolicy = req.RetryPolicy
	job.RunTimeoutSecs = req.RunTimeoutSecs
	job.RetryPriorityBoost = req.RetryPriorityBoost
	job.PoisonPillThreshold = req.PoisonPillThreshold
	job.RunTTLSecs = req.RunTTLSecs
}

func setNewJobChains(job *domain.Job, req *CreateJobRequest) {
	job.OnCompleteTriggerWorkflow = req.OnCompleteTriggerWorkflow
	job.OnCompleteTriggerJob = req.OnCompleteTriggerJob
	job.OnCompletePayloadMapping = req.OnCompletePayloadMapping
	job.OnFailureTriggerJob = req.OnFailureTriggerJob
	job.OnFailureTriggerWorkflow = req.OnFailureTriggerWorkflow
	job.OnFailurePayloadMapping = req.OnFailurePayloadMapping
}

// storeJob admits and stores a new job and tells the analytics export about it.
// It invalidates no cache: the id is generated here, so no node can hold anything
// under it. failed is what a server fault says.
func (s *Server) storeJob(ctx context.Context, job *domain.Job, failed string) error {
	if err := s.insertJob(ctx, job, failed); err != nil {
		return err
	}
	s.enqueueJobMetadata(job)
	return nil
}

// insertJob is storeJob without the export, for a batch that may still roll an
// insert back.
func (s *Server) insertJob(ctx context.Context, job *domain.Job, failed string) error {
	if err := s.admitCreateJob(ctx, job); err != nil {
		return err
	}
	if err := s.createJobRow(ctx, job); err != nil {
		if errors.Is(err, store.ErrJobSlugConflict) {
			return huma.Error409Conflict(err.Error())
		}
		if _, ok := errors.AsType[huma.StatusError](err); ok {
			return err
		}
		return internalError(failed, err)
	}
	return nil
}

func (s *Server) resolveCreateJobSigningSecret(req *CreateJobRequest) (string, error) {
	signingSecret := req.EndpointSigningSecret
	if req.WebhookSecret != "" {
		if signingSecret != "" && signingSecret != req.WebhookSecret {
			slog.Warn("both webhook_secret and endpoint_signing_secret supplied on job create; using webhook_secret",
				fieldProjectID, req.ProjectID, fieldSlug, req.Slug)
		}
		signingSecret = req.WebhookSecret
	}
	sealed, err := s.encryptEndpointSigningSecret(signingSecret)
	if err != nil {
		return "", err
	}
	return s.ensureEndpointSigningSecret(sealed)
}

// validateCreateJobFields validates the scalar and cron fields on a CreateJobRequest,
// applies defaults, and checks plan gates that do not depend on execution mode.
// It mutates req to apply defaults (MaxAttempts, TimeoutSecs, RetryPriorityBoost).
func (s *Server) validateCreateJobFields(ctx context.Context, req *CreateJobRequest) error {
	if err := validateCreateJobRequest(req); err != nil {
		return err
	}
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return err
	}
	if err := requireEnvironmentMatch(ctx, req.EnvironmentID); err != nil {
		return huma.Error403Forbidden("environment_id does not match authenticated environment")
	}
	if err := s.checkCreateJobTarget(ctx, req); err != nil {
		return err
	}
	s.applyCreateJobDefaults(req)
	if req.TimeoutSecs > maxAttemptTimeoutSecs {
		return huma.Error400BadRequest("timeout_secs must not exceed 86400 (24 hours)")
	}
	if err := validateCreateJobCronFields(req); err != nil {
		return err
	}
	if err := s.checkProjectScheduleInterval(ctx, req.ProjectID, req.Cron); err != nil {
		return err
	}
	if err := s.checkCreateJobPolicies(req); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	return nil
}

// checkCreateJobTarget checks the names of a new job and the addresses it calls.
func (s *Server) checkCreateJobTarget(ctx context.Context, req *CreateJobRequest) error {
	if err := validateJobName(req.Name); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if err := validateJobSlug(req.Slug); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if req.EndpointURL != "" {
		if err := s.validateEndpointURL(ctx, req.EndpointURL); err != nil {
			return huma.Error400BadRequest("invalid endpoint_url: " + err.Error())
		}
	}
	if req.FallbackEndpointURL != "" {
		if err := s.validateEndpointURL(ctx, req.FallbackEndpointURL); err != nil {
			return huma.Error400BadRequest("invalid fallback_endpoint_url: " + err.Error())
		}
	}
	return nil
}

func (s *Server) applyCreateJobDefaults(req *CreateJobRequest) {
	if req.MaxAttempts == 0 {
		req.MaxAttempts = s.defaultJobMaxAttempts()
	}
	if req.TimeoutSecs == 0 {
		req.TimeoutSecs = s.defaultJobTimeoutSecs()
	}
	if req.RetryPriorityBoost == 0 {
		req.RetryPriorityBoost = 1
	}
}

// checkCreateJobPolicies checks the retry, tag, window and queue settings, in
// that order.
func (s *Server) checkCreateJobPolicies(req *CreateJobRequest) error {
	if err := validateRetryConfig(req.RetryStrategy, req.RetryDelaysSecs); err != nil {
		return err
	}
	if err := validateJobRetryPolicy(req.RetryPolicy); err != nil {
		return err
	}
	if len(req.Tags) > 0 {
		if err := validateTags(req.Tags); err != nil {
			return err
		}
	}
	if err := checkTriggerWindowsExclusive(req.DebounceWindowSecs, req.BatchWindowSecs); err != nil {
		return err
	}
	if err := domain.ValidateTriggerWindows(req.DebounceWindowSecs, req.BatchWindowSecs); err != nil {
		return err
	}
	if err := s.validateWindowsAgainstRetention(req.RateLimitWindowSecs, req.DedupWindowSecs); err != nil {
		return err
	}
	return validateQueueName(req.QueueName)
}

// What a job gets when neither the request nor the configuration says.
const (
	fallbackJobMaxAttempts = 3
	fallbackJobTimeoutSecs = 300
)

// resolveAndCheckExecMode determines the execution mode and validates it
// against plan gates. Returns the resolved ExecutionMode.
func (s *Server) resolveAndCheckExecMode(req *CreateJobRequest) (domain.ExecutionMode, error) {
	execMode := domain.ExecutionMode(req.ExecutionMode)
	if execMode == "" {
		execMode = domain.ExecutionModeHTTP
	}
	switch execMode {
	case domain.ExecutionModeHTTP:
		if err := validateEndpointNotEmpty(req.EndpointURL); err != nil {
			return "", huma.Error400BadRequest(err.Error())
		}
	case domain.ExecutionModeWorker:
		// Worker mode: execution is handled by a connected worker process.
	}
	return execMode, nil
}

func (s *Server) defaultJobMaxAttempts() int {
	if s.config != nil && s.config.DefaultJobMaxAttempts > 0 {
		return s.config.DefaultJobMaxAttempts
	}
	return fallbackJobMaxAttempts
}

func (s *Server) defaultJobTimeoutSecs() int {
	if s.config != nil && s.config.DefaultJobTimeoutSecs > 0 {
		return s.config.DefaultJobTimeoutSecs
	}
	return fallbackJobTimeoutSecs
}
