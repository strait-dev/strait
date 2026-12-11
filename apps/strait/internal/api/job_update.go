package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

type UpdateJobRequest struct {
	Name                      *string             `json:"name,omitempty"`
	Slug                      *string             `json:"slug,omitempty"`
	GroupID                   *string             `json:"group_id,omitempty"`
	Description               *string             `json:"description,omitempty"`
	Cron                      *string             `json:"cron,omitempty"`
	PayloadSchema             *json.RawMessage    `json:"payload_schema,omitempty"`
	Tags                      *map[string]string  `json:"tags,omitempty"`
	EndpointURL               *string             `json:"endpoint_url,omitempty" validate:"omitempty,url"`
	EndpointSigningSecret     *string             `json:"endpoint_signing_secret,omitempty" validate:"omitempty,min=16,max=4096"`
	WebhookSecret             *string             `json:"webhook_secret,omitempty" validate:"omitempty,min=16,max=4096" doc:"Alias of endpoint_signing_secret used by the Go SDK. When both are set, webhook_secret wins and a warning is logged."`
	FallbackEndpointURL       *string             `json:"fallback_endpoint_url,omitempty" validate:"omitempty,url"`
	MaxAttempts               *int                `json:"max_attempts,omitempty" validate:"omitempty,min=1,max=100"`
	TimeoutSecs               *int                `json:"timeout_secs,omitempty" validate:"omitempty,min=1"`
	MaxConcurrency            *int                `json:"max_concurrency,omitempty" validate:"omitempty,min=0"`
	MaxConcurrencyPerKey      *int                `json:"max_concurrency_per_key,omitempty" validate:"omitempty,min=0"`
	ExecutionWindowCron       *string             `json:"execution_window_cron,omitempty"`
	Timezone                  *string             `json:"timezone,omitempty"`
	RateLimitMax              *int                `json:"rate_limit_max,omitempty" validate:"omitempty,min=0"`
	RateLimitWindowSecs       *int                `json:"rate_limit_window_secs,omitempty" validate:"omitempty,min=0"`
	DedupWindowSecs           *int                `json:"dedup_window_secs,omitempty" validate:"omitempty,min=0"`
	RunTTLSecs                *int                `json:"run_ttl_secs,omitempty" validate:"omitempty,min=0"`
	RetryStrategy             *string             `json:"retry_strategy,omitempty" validate:"omitempty,oneof=exponential linear fixed custom"`
	RetryDelaysSecs           *[]int              `json:"retry_delays_secs,omitempty"`
	RetryPolicy               *domain.RetryPolicy `json:"retry_policy,omitempty"`
	RunTimeoutSecs            *int                `json:"run_timeout_secs,omitempty" validate:"omitempty,min=0,max=2592000"`
	RetryPriorityBoost        *int                `json:"retry_priority_boost,omitempty" validate:"omitempty,min=0,max=10"`
	EnvironmentID             *string             `json:"environment_id,omitempty"`
	Enabled                   *bool               `json:"enabled,omitempty"`
	VersionPolicy             *string             `json:"version_policy,omitempty" validate:"omitempty,oneof=pin"`
	BackwardsCompatible       *bool               `json:"backwards_compatible,omitempty"`
	DefaultRunMetadata        *map[string]string  `json:"default_run_metadata,omitempty"`
	ResultSchema              *json.RawMessage    `json:"result_schema,omitempty"`
	CronOverlapPolicy         *string             `json:"cron_overlap_policy,omitempty" validate:"omitempty,oneof=allow skip cancel_running"`
	DebounceWindowSecs        *int                `json:"debounce_window_secs,omitempty" validate:"omitempty,min=0" doc:"Seconds a trigger waits for a newer one with the same debounce key. At most 86400."`
	BatchWindowSecs           *int                `json:"batch_window_secs,omitempty" validate:"omitempty,min=0" doc:"Seconds triggers are collected into one batch run. At most 86400."`
	BatchMaxSize              *int                `json:"batch_max_size,omitempty" validate:"omitempty,min=0"`
	ExecutionMode             *string             `json:"execution_mode,omitempty" validate:"omitempty,oneof=http worker"`
	QueueName                 *string             `json:"queue_name,omitempty"`
	PoisonPillThreshold       *int                `json:"poison_pill_threshold,omitempty" validate:"omitempty,min=1" doc:"Consecutive identical errors before auto-quarantine to DLQ. NULL or 0 disables."`
	OnCompleteTriggerWorkflow *string             `json:"on_complete_trigger_workflow,omitempty"`
	OnCompleteTriggerJob      *string             `json:"on_complete_trigger_job,omitempty"`
	OnCompletePayloadMapping  *json.RawMessage    `json:"on_complete_payload_mapping,omitempty"`
	OnFailureTriggerJob       *string             `json:"on_failure_trigger_job,omitempty"`
	OnFailureTriggerWorkflow  *string             `json:"on_failure_trigger_workflow,omitempty"`
	OnFailurePayloadMapping   *json.RawMessage    `json:"on_failure_payload_mapping,omitempty"`
}

// UpdateJobInput is the typed input for updating a job.
type UpdateJobInput struct {
	JobID string `path:"jobID"`
	Body  UpdateJobRequest
}

// UpdateJobOutput is the typed output for updating a job.
type UpdateJobOutput struct {
	Body *domain.Job
}

func (s *Server) handleUpdateJob(ctx context.Context, input *UpdateJobInput) (*UpdateJobOutput, error) {
	req := input.Body

	job, err := s.loadMutableJob(ctx, input.JobID)
	if err != nil {
		return nil, err
	}

	if err := s.validateUpdateJobRequest(req, job); err != nil {
		return nil, err
	}
	if req.Cron != nil {
		if err := s.checkProjectScheduleInterval(ctx, job.ProjectID, *req.Cron); err != nil {
			return nil, err
		}
	}

	if err := s.applyJobBasicUpdate(job, req); err != nil {
		return nil, err
	}
	if err := s.applyJobEndpointUpdate(ctx, job, req); err != nil {
		return nil, err
	}
	if err := s.applyJobExecutionUpdate(ctx, job, req); err != nil {
		return nil, err
	}
	if err := s.applyJobMetadataUpdate(job, req); err != nil {
		return nil, err
	}
	applyJobChainingUpdate(job, req)
	// The saved job is checked, not only the fields in the request: the chain
	// receives what this job returns.
	if err := s.requireChainEnvironment(ctx, job); err != nil {
		return nil, err
	}
	if err := s.finalizeUpdatedJobFields(ctx, job); err != nil {
		return nil, err
	}

	if err := s.persistUpdatedJob(ctx, job, req); err != nil {
		return nil, err
	}

	return &UpdateJobOutput{Body: job}, nil
}

func (s *Server) applyJobBasicUpdate(job *domain.Job, req UpdateJobRequest) error {
	if req.Name != nil {
		job.Name = *req.Name
	}
	if req.Slug != nil {
		job.Slug = *req.Slug
	}
	if req.GroupID != nil {
		job.GroupID = *req.GroupID
	}
	if req.Description != nil {
		job.Description = *req.Description
	}
	if req.Cron != nil {
		job.Cron = *req.Cron
	}
	if req.PayloadSchema != nil {
		job.PayloadSchema = *req.PayloadSchema
	}
	if req.Tags != nil {
		if err := validateTags(*req.Tags); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
		job.Tags = *req.Tags
	}
	return nil
}

//nolint:gocyclo,cyclop // The SSRF guard of every endpoint field stays in one place.
func (s *Server) applyJobEndpointUpdate(ctx context.Context, job *domain.Job, req UpdateJobRequest) error {
	nextEndpointURL := job.EndpointURL
	nextFallbackEndpointURL := job.FallbackEndpointURL
	if req.EndpointURL != nil {
		nextEndpointURL = *req.EndpointURL
	}
	if req.FallbackEndpointURL != nil {
		nextFallbackEndpointURL = *req.FallbackEndpointURL
	}
	if err := s.requireSecretsWriteForSecretBearingEndpointChange(ctx, job, nextEndpointURL, nextFallbackEndpointURL); err != nil {
		return err
	}
	if req.EndpointURL != nil {
		if err := s.validateEndpointURL(ctx, *req.EndpointURL); err != nil {
			return huma.Error400BadRequest("invalid endpoint_url: " + err.Error())
		}
		job.EndpointURL = *req.EndpointURL
	}
	if req.WebhookSecret != nil || req.EndpointSigningSecret != nil {
		var signingSecret string
		switch {
		case req.WebhookSecret != nil && req.EndpointSigningSecret != nil && *req.WebhookSecret != *req.EndpointSigningSecret:
			slog.Warn("both webhook_secret and endpoint_signing_secret supplied on job update; using webhook_secret",
				fieldJobID, job.ID, fieldProjectID, job.ProjectID)
			signingSecret = *req.WebhookSecret
		case req.WebhookSecret != nil:
			signingSecret = *req.WebhookSecret
		default:
			signingSecret = *req.EndpointSigningSecret
		}
		signingSecret, err := s.encryptEndpointSigningSecret(signingSecret)
		if err != nil {
			return internalError("failed to encrypt endpoint signing secret", err)
		}
		job.EndpointSigningSecret = signingSecret
	}
	if req.FallbackEndpointURL != nil {
		job.FallbackEndpointURL = *req.FallbackEndpointURL
	}
	return nil
}

func (s *Server) applyJobExecutionUpdate(ctx context.Context, job *domain.Job, req UpdateJobRequest) error {
	if req.MaxAttempts != nil {
		job.MaxAttempts = *req.MaxAttempts
	}
	if req.TimeoutSecs != nil {
		if *req.TimeoutSecs > maxAttemptTimeoutSecs {
			return huma.Error400BadRequest("timeout_secs must not exceed 86400 (24 hours)")
		}
		job.TimeoutSecs = *req.TimeoutSecs
	}
	if req.MaxConcurrency != nil {
		job.MaxConcurrency = *req.MaxConcurrency
	}
	if req.MaxConcurrencyPerKey != nil {
		job.MaxConcurrencyPerKey = *req.MaxConcurrencyPerKey
	}
	if req.ExecutionWindowCron != nil {
		job.ExecutionWindowCron = *req.ExecutionWindowCron
	}
	if req.Timezone != nil {
		job.Timezone = *req.Timezone
	}
	if req.RunTTLSecs != nil {
		job.RunTTLSecs = *req.RunTTLSecs
	}
	if req.RunTimeoutSecs != nil {
		job.RunTimeoutSecs = *req.RunTimeoutSecs
	}
	applyJobTriggerWindowUpdate(job, req)
	applyJobRetryUpdate(job, req)
	if req.EnvironmentID != nil {
		if err := requireEnvironmentMatch(ctx, *req.EnvironmentID); err != nil {
			return huma.Error403Forbidden("environment_id does not match authenticated environment")
		}
		job.EnvironmentID = *req.EnvironmentID
	}
	return nil
}

func applyJobTriggerWindowUpdate(job *domain.Job, req UpdateJobRequest) {
	if req.RateLimitMax != nil {
		job.RateLimitMax = *req.RateLimitMax
	}
	if req.RateLimitWindowSecs != nil {
		job.RateLimitWindowSecs = *req.RateLimitWindowSecs
	}
	if req.DedupWindowSecs != nil {
		job.DedupWindowSecs = *req.DedupWindowSecs
	}
	if req.DebounceWindowSecs != nil {
		job.DebounceWindowSecs = *req.DebounceWindowSecs
	}
	if req.BatchWindowSecs != nil {
		job.BatchWindowSecs = *req.BatchWindowSecs
	}
	if req.BatchMaxSize != nil {
		job.BatchMaxSize = *req.BatchMaxSize
	}
}

func applyJobRetryUpdate(job *domain.Job, req UpdateJobRequest) {
	if req.RetryStrategy != nil {
		job.RetryStrategy = *req.RetryStrategy
	}
	if req.RetryPolicy != nil {
		job.RetryPolicy = req.RetryPolicy
	}
	if req.RetryDelaysSecs != nil {
		job.RetryDelaysSecs = *req.RetryDelaysSecs
	}
	if req.RetryPriorityBoost != nil {
		job.RetryPriorityBoost = *req.RetryPriorityBoost
	}
}

func (s *Server) applyJobMetadataUpdate(job *domain.Job, req UpdateJobRequest) error {
	if req.Enabled != nil {
		job.Enabled = *req.Enabled
	}
	if req.VersionPolicy != nil {
		job.VersionPolicy = domain.VersionPolicy(*req.VersionPolicy)
	}
	if req.BackwardsCompatible != nil {
		job.BackwardsCompatible = *req.BackwardsCompatible
	}
	if req.DefaultRunMetadata != nil {
		job.DefaultRunMetadata = *req.DefaultRunMetadata
	}
	if req.ResultSchema != nil {
		job.ResultSchema = *req.ResultSchema
	}
	if req.CronOverlapPolicy != nil && *req.CronOverlapPolicy != "" {
		job.CronOverlapPolicy = domain.CronOverlapPolicy(*req.CronOverlapPolicy)
	}
	if req.ExecutionMode != nil {
		mode := domain.ExecutionMode(*req.ExecutionMode)
		job.ExecutionMode = mode
	}
	if req.QueueName != nil {
		if err := validateQueueName(*req.QueueName); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
		job.Queue = normalizeJobQueueName(*req.QueueName)
	}
	if req.PoisonPillThreshold != nil {
		job.PoisonPillThreshold = req.PoisonPillThreshold
	}
	return nil
}

func applyJobChainingUpdate(job *domain.Job, req UpdateJobRequest) {
	if req.OnCompleteTriggerWorkflow != nil {
		job.OnCompleteTriggerWorkflow = *req.OnCompleteTriggerWorkflow
	}
	if req.OnCompleteTriggerJob != nil {
		job.OnCompleteTriggerJob = *req.OnCompleteTriggerJob
	}
	if req.OnCompletePayloadMapping != nil {
		job.OnCompletePayloadMapping = *req.OnCompletePayloadMapping
	}
	if req.OnFailureTriggerJob != nil {
		job.OnFailureTriggerJob = *req.OnFailureTriggerJob
	}
	if req.OnFailureTriggerWorkflow != nil {
		job.OnFailureTriggerWorkflow = *req.OnFailureTriggerWorkflow
	}
	if req.OnFailurePayloadMapping != nil {
		job.OnFailurePayloadMapping = *req.OnFailurePayloadMapping
	}
}

func (s *Server) finalizeUpdatedJobFields(ctx context.Context, job *domain.Job) error {
	if job.FallbackEndpointURL != "" {
		if err := s.validateEndpointURL(ctx, job.FallbackEndpointURL); err != nil {
			return huma.Error400BadRequest("invalid fallback_endpoint_url: " + err.Error())
		}
	}
	if job.ExecutionMode == domain.ExecutionModeHTTP {
		if err := validateEndpointNotEmpty(job.EndpointURL); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	job.Queue = normalizeJobQueueName(job.Queue)
	return nil
}

func (s *Server) loadMutableJob(ctx context.Context, jobID string) (*domain.Job, error) {
	job, err := s.tenantJob(ctx, jobID)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			return nil, huma.Error404NotFound("job not found")
		}
		return nil, internalError("failed to get job", err)
	}
	if err := requireProjectMatch(ctx, job.ProjectID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}
	if err := requireEnvironmentMatch(ctx, job.EnvironmentID); err != nil {
		return nil, huma.Error404NotFound("job not found")
	}
	return job, nil
}

// validateUpdateJobRequest checks request-local and cross-field constraints
// before handleUpdateJob mutates the loaded job in place.
func (s *Server) validateUpdateJobRequest(req UpdateJobRequest, current *domain.Job) error {
	// The checks run in this order, and the first refusal is the answer.
	if err := validateUpdatedJobIdentity(req); err != nil {
		return err
	}
	if err := validateUpdatedJobSchedule(req); err != nil {
		return err
	}
	if err := validateUpdatedJobRetry(req); err != nil {
		return err
	}
	return s.validateUpdatedJobWindows(req, current)
}

func validateUpdatedJobIdentity(req UpdateJobRequest) error {
	if req.Name != nil {
		if err := validateJobName(*req.Name); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	if req.Slug != nil {
		if err := validateJobSlug(*req.Slug); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	if req.EndpointURL != nil {
		if err := validateEndpointNotEmpty(*req.EndpointURL); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	return nil
}

func validateUpdatedJobSchedule(req UpdateJobRequest) error {
	if err := validateOptionalCron(req.Cron, "invalid cron expression"); err != nil {
		return err
	}
	if req.Cron != nil && *req.Cron != "" {
		if err := checkScheduleInterval(*req.Cron); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	if err := validateOptionalCron(req.ExecutionWindowCron, "invalid execution_window_cron expression"); err != nil {
		return err
	}
	return nil
}

func validateUpdatedJobRetry(req UpdateJobRequest) error {
	if err := validateJobRetryPolicy(req.RetryPolicy); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if req.RetryStrategy != nil {
		if err := validateRetryConfig(*req.RetryStrategy, nil); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	if req.RetryDelaysSecs != nil {
		if err := validateRetryConfig("", *req.RetryDelaysSecs); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	return nil
}

func (s *Server) validateUpdatedJobWindows(req UpdateJobRequest, current *domain.Job) error {
	if err := domain.ValidateTriggerWindows(lo.FromPtr(req.DebounceWindowSecs), lo.FromPtr(req.BatchWindowSecs)); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	// Only a change to a window is checked against the other, so a job can still
	// be edited whatever its stored windows are.
	if req.DebounceWindowSecs != nil || req.BatchWindowSecs != nil {
		if err := checkTriggerWindowsExclusive(
			lo.FromPtrOr(req.DebounceWindowSecs, current.DebounceWindowSecs),
			lo.FromPtrOr(req.BatchWindowSecs, current.BatchWindowSecs),
		); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	rateLimitWindowSecs := current.RateLimitWindowSecs
	if req.RateLimitWindowSecs != nil {
		rateLimitWindowSecs = *req.RateLimitWindowSecs
	}
	dedupWindowSecs := current.DedupWindowSecs
	if req.DedupWindowSecs != nil {
		dedupWindowSecs = *req.DedupWindowSecs
	}
	if err := s.validateWindowsAgainstRetention(rateLimitWindowSecs, dedupWindowSecs); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	return nil
}

func (s *Server) persistUpdatedJob(ctx context.Context, job *domain.Job, req UpdateJobRequest) error {
	job.UpdatedBy = actorFromContext(ctx)

	scope, err := requestScopeIn(ctx, job.ProjectID)
	if err != nil {
		return err
	}
	if err := s.store.UpdateJob(ctx, scope, job); err != nil {
		if errors.Is(err, store.ErrJobVersionConflict) {
			return huma.Error409Conflict("job was modified concurrently -- retry with latest version")
		}
		if errors.Is(err, store.ErrJobNotFound) {
			return huma.Error404NotFound("job not found")
		}
		if _, ok := errors.AsType[huma.StatusError](err); ok {
			return err
		}
		return internalError("failed to update job", err)
	}
	s.invalidateWorkerJobCache(ctx, job.ID, job.CacheVersion)

	s.enqueueJobMetadata(job)

	s.emitAuditEvent(ctx, domain.AuditActionJobUpdated, fieldJob, job.ID, map[string]any{
		fieldChanges: sanitizedJobUpdateAuditChanges(req),
		fieldName:    job.Name,
		fieldSlug:    job.Slug,
	})

	return nil
}
