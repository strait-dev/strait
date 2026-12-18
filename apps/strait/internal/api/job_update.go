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
	Name                  *string             `json:"name,omitempty"`
	Slug                  *string             `json:"slug,omitempty"`
	GroupID               *string             `json:"group_id,omitempty"`
	Description           *string             `json:"description,omitempty"`
	Cron                  *string             `json:"cron,omitempty"`
	PayloadSchema         *json.RawMessage    `json:"payload_schema,omitempty"`
	Tags                  *map[string]string  `json:"tags,omitempty"`
	EndpointURL           *string             `json:"endpoint_url,omitempty" validate:"omitempty,url"`
	EndpointSigningSecret *string             `json:"endpoint_signing_secret,omitempty" validate:"omitempty,min=16,max=4096"`
	WebhookSecret         *string             `json:"webhook_secret,omitempty" validate:"omitempty,min=16,max=4096" doc:"Alias of endpoint_signing_secret used by the Go SDK. When both are set, webhook_secret wins and a warning is logged."`
	FallbackEndpointURL   *string             `json:"fallback_endpoint_url,omitempty" validate:"omitempty,url"`
	MaxAttempts           *int                `json:"max_attempts,omitempty" validate:"omitempty,min=1,max=100"`
	TimeoutSecs           *int                `json:"timeout_secs,omitempty" validate:"omitempty,min=1"`
	MaxConcurrency        *int                `json:"max_concurrency,omitempty" validate:"omitempty,min=0"`
	MaxConcurrencyPerKey  *int                `json:"max_concurrency_per_key,omitempty" validate:"omitempty,min=0"`
	ExecutionWindowCron   *string             `json:"execution_window_cron,omitempty"`
	Timezone              *string             `json:"timezone,omitempty"`
	RateLimitMax          *int                `json:"rate_limit_max,omitempty" validate:"omitempty,min=0"`
	RateLimitWindowSecs   *int                `json:"rate_limit_window_secs,omitempty" validate:"omitempty,min=0"`
	DedupWindowSecs       *int                `json:"dedup_window_secs,omitempty" validate:"omitempty,min=0"`
	RunTTLSecs            *int                `json:"run_ttl_secs,omitempty" validate:"omitempty,min=0"`
	RetryStrategy         *string             `json:"retry_strategy,omitempty" validate:"omitempty,oneof=exponential linear fixed custom"`
	RetryDelaysSecs       *[]int              `json:"retry_delays_secs,omitempty"`
	RetryPolicy           *domain.RetryPolicy `json:"retry_policy,omitempty"`
	RunTimeoutSecs        *int                `json:"run_timeout_secs,omitempty" validate:"omitempty,min=0,max=2592000"`
	RetryPriorityBoost    *int                `json:"retry_priority_boost,omitempty" validate:"omitempty,min=0,max=10"`
	EnvironmentID         *string             `json:"environment_id,omitempty"`
	Enabled               *bool               `json:"enabled,omitempty"`
	VersionPolicy         *string             `json:"version_policy,omitempty" validate:"omitempty,oneof=pin"`
	BackwardsCompatible   *bool               `json:"backwards_compatible,omitempty"`
	DefaultRunMetadata    *map[string]string  `json:"default_run_metadata,omitempty"`
	ResultSchema          *json.RawMessage    `json:"result_schema,omitempty"`
	CronOverlapPolicy     *string             `json:"cron_overlap_policy,omitempty" validate:"omitempty,oneof=allow skip cancel_running"`
	DebounceWindowSecs    *int                `json:"debounce_window_secs,omitempty" validate:"omitempty,min=0" doc:"Seconds a trigger waits for a newer one with the same debounce key. At most 86400."`
	BatchWindowSecs       *int                `json:"batch_window_secs,omitempty" validate:"omitempty,min=0" doc:"Seconds triggers are collected into one batch run. At most 86400."`
	BatchMaxSize          *int                `json:"batch_max_size,omitempty" validate:"omitempty,min=0"`
	ExecutionMode         *string             `json:"execution_mode,omitempty" validate:"omitempty,oneof=http worker"`
	QueueName             *string             `json:"queue_name,omitempty"`
	PoisonPillThreshold   *int                `json:"poison_pill_threshold,omitempty" validate:"omitempty,min=1" doc:"Consecutive identical errors before auto-quarantine to DLQ. NULL or 0 disables."`
}

// UpdateJobInput is the typed input for updating a job.
type UpdateJobInput struct {
	JobID string `path:"jobID"`
	// The handler validates the request fields directly at its start, so the
	// generic reflection pass skips the body.
	Body UpdateJobRequest `validate:"-"` //nolint:revive // "-" skips the nested struct in go-playground validator
}

// UpdateJobOutput is the typed output for updating a job.
type UpdateJobOutput struct {
	Body *domain.Job
}

func (s *Server) handleUpdateJob(ctx context.Context, input *UpdateJobInput) (*UpdateJobOutput, error) {
	req := input.Body
	if err := validateUpdateJobRequestFields(req); err != nil {
		return nil, err
	}

	job, err := editRow(ctx, s, store.EditedJob, input.JobID, func(ctx context.Context) (*domain.Job, string, error) {
		job, err := s.ownedJob(ctx, input.JobID)
		if err != nil {
			return nil, "", err
		}
		if err := s.editJob(ctx, job, req); err != nil {
			return nil, job.ProjectID, err
		}
		return job, job.ProjectID, nil
	})
	if err != nil {
		return nil, err
	}

	s.invalidateWorkerJobCache(ctx, job.ID, job.CacheVersion)
	s.enqueueJobMetadata(job)
	s.emitAuditEvent(ctx, domain.AuditActionJobUpdated, fieldJob, job.ID, map[string]any{
		fieldChanges: sanitizedJobUpdateAuditChanges(req),
		fieldName:    job.Name,
		fieldSlug:    job.Slug,
	})
	return &UpdateJobOutput{Body: redactedJob(job)}, nil
}

// editJob checks the request against job, applies it and writes the job.
func (s *Server) editJob(ctx context.Context, job *domain.Job, req UpdateJobRequest) error {
	savedCron := job.Cron
	if err := s.prepareJobUpdate(ctx, job, req); err != nil {
		return err
	}
	if err := s.admitSchedule(ctx, job.ProjectID, savedCron, job.Cron); err != nil {
		return err
	}
	return s.persistUpdatedJob(ctx, job)
}

// prepareJobUpdate checks the request against job and applies it to job. It writes nothing.
func (s *Server) prepareJobUpdate(ctx context.Context, job *domain.Job, req UpdateJobRequest) error {
	if err := s.validateUpdateJobRequest(req, job); err != nil {
		return err
	}
	if req.Cron != nil {
		if err := s.checkProjectScheduleInterval(ctx, job.ProjectID, *req.Cron); err != nil {
			return err
		}
	}

	if err := s.applyJobBasicUpdate(job, req); err != nil {
		return err
	}
	if err := s.applyJobEndpointUpdate(ctx, job, req); err != nil {
		return err
	}
	if err := s.applyJobExecutionUpdate(ctx, job, req); err != nil {
		return err
	}
	if err := s.applyJobMetadataUpdate(job, req); err != nil {
		return err
	}
	// The saved job is checked, not only the fields in the request: the chain
	// receives what this job returns.
	return s.finalizeUpdatedJobFields(ctx, job)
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
	next := addressOf(job)
	next.endpointURL = lo.FromPtrOr(req.EndpointURL, next.endpointURL)
	next.fallbackURL = lo.FromPtrOr(req.FallbackEndpointURL, next.fallbackURL)
	next.environmentID = lo.FromPtrOr(req.EnvironmentID, next.environmentID)
	if req.ExecutionMode != nil {
		next.workerMode = *req.ExecutionMode == string(domain.ExecutionModeWorker)
	}
	if err := s.requireSecretsWriteToEdit(ctx, job, next); err != nil {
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

// validateUpdateJobRequest checks request-local and cross-field constraints
// before handleUpdateJob mutates the loaded job in place.
func (s *Server) validateUpdateJobRequest(req UpdateJobRequest, current *domain.Job) error {
	// The checks run in this order, and the first refusal is the answer.
	if err := validateUpdatedJobIdentity(req, current); err != nil {
		return err
	}
	if err := validateUpdatedJobSchedule(req, current); err != nil {
		return err
	}
	if err := checkJobSchemas(lo.FromPtr(req.PayloadSchema), lo.FromPtr(req.ResultSchema)); err != nil {
		return err
	}
	if err := validateUpdatedJobRetry(req); err != nil {
		return err
	}
	return s.validateUpdatedJobWindows(req, current)
}

func validateUpdatedJobIdentity(req UpdateJobRequest, current *domain.Job) error {
	if req.Name != nil {
		if err := validateJobName(*req.Name); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	// A slug sent back as it is stored is not a change, so an older one stays editable.
	if req.Slug != nil && *req.Slug != current.Slug {
		if err := validateJobSlug(*req.Slug); err != nil {
			return fieldRefused(fieldSlug, err)
		}
	}
	if req.EndpointURL != nil {
		if err := validateEndpointNotEmpty(*req.EndpointURL); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	return nil
}

// validateUpdatedJobSchedule checks the schedule fields the request sends. A new schedule or window
// is read in the time zone the job will have, so that zone is checked with it, also when it is the
// stored one.
func validateUpdatedJobSchedule(req UpdateJobRequest, current *domain.Job) error {
	cron, windowCron := lo.FromPtr(req.Cron), lo.FromPtr(req.ExecutionWindowCron)
	timezone := lo.FromPtr(req.Timezone)
	if req.Timezone == nil && (cron != "" || windowCron != "") {
		timezone = current.Timezone
	}
	return checkJobSchedule(cron, windowCron, timezone)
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

func (s *Server) persistUpdatedJob(ctx context.Context, job *domain.Job) error {
	job.UpdatedBy = actorFromContext(ctx)

	scope, err := requestScopeIn(ctx, job.ProjectID)
	if err != nil {
		return err
	}
	if err := s.jobStore().UpdateJob(ctx, scope, job); err != nil {
		if errors.Is(err, store.ErrRowChanged) {
			return err
		}
		if errors.Is(err, store.ErrJobNotFound) {
			return huma.Error404NotFound("job not found")
		}
		if _, ok := errors.AsType[huma.StatusError](err); ok {
			return err
		}
		return internalError("failed to update job", err)
	}
	return nil
}
