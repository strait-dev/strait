package rest

import (
	"encoding/json"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// answersOf turns rows of the engine into what the API sends. A field of an engine type reaches a customer only when
// the type here has it too.
func answersOf[T, A any](rows []T, answer func(*T) *A) []A {
	return lo.Map(rows, func(row T, _ int) A { return *answer(&row) })
}

// Job is a job as the API sends it.
type Job struct {
	ID                   string              `json:"id"`
	ProjectID            string              `json:"project_id"`
	GroupID              string              `json:"job_group_id,omitempty"`
	Name                 string              `json:"name"`
	Slug                 string              `json:"slug"`
	Description          string              `json:"description,omitempty"`
	PayloadSchema        json.RawMessage     `json:"payload_schema,omitempty"`
	Tags                 map[string]string   `json:"tags,omitempty"`
	EndpointURL          string              `json:"endpoint_url"`
	FallbackEndpointURL  string              `json:"fallback_endpoint_url,omitempty"`
	MaxAttempts          int                 `json:"max_attempts"`
	TimeoutSecs          int                 `json:"timeout_secs"`
	MaxConcurrency       int                 `json:"max_concurrency,omitempty"`
	MaxConcurrencyPerKey int                 `json:"max_concurrency_per_key,omitempty"`
	RunWindowCron        string              `json:"run_window_cron,omitempty"`
	Timezone             string              `json:"timezone,omitempty" doc:"The time zone of the run window. Empty follows the project."`
	RateLimitMax         int                 `json:"rate_limit_max,omitempty"`
	RateLimitWindowSecs  int                 `json:"rate_limit_window_secs,omitempty"`
	DedupWindowSecs      int                 `json:"dedup_window_secs,omitempty"`
	Enabled              bool                `json:"enabled"`
	PausedAt             *time.Time          `json:"paused_at,omitempty"`
	PauseReason          string              `json:"pause_reason,omitempty"`
	WebhookURL           string              `json:"webhook_url,omitempty"`
	RunTTLSecs           int                 `json:"run_ttl_secs,omitempty"`
	RetryStrategy        string              `json:"retry_strategy,omitempty"`
	RetryDelaysSecs      []int               `json:"retry_delays_secs,omitempty"`
	RetryPolicy          *domain.RetryPolicy `json:"retry_policy,omitempty"`
	// RunTimeoutSecs bounds the whole run, retries and waits included. Zero means no limit.
	RunTimeoutSecs           int                  `json:"run_timeout_secs,omitempty"`
	RetryPriorityBoost       int                  `json:"retry_priority_boost,omitempty"`
	DeadLetterAlertThreshold *int                 `json:"dead_letter_alert_threshold,omitempty"`
	QueueDepthAlertThreshold *int                 `json:"queue_depth_alert_threshold,omitempty"`
	PoisonPillThreshold      *int                 `json:"poison_pill_threshold,omitempty"`
	EnvironmentID            string               `json:"environment_id,omitempty"`
	DefaultRunMetadata       map[string]string    `json:"default_run_metadata,omitempty"`
	Version                  int                  `json:"version"`
	VersionID                string               `json:"version_id,omitempty"`
	VersionPolicy            domain.VersionPolicy `json:"version_policy,omitempty" enum:"pin,latest,minor"`
	BackwardsCompatible      bool                 `json:"backwards_compatible,omitempty"`
	ResultSchema             json.RawMessage      `json:"result_schema,omitempty"`
	DebounceWindowSecs       int                  `json:"debounce_window_secs,omitempty"`
	BatchWindowSecs          int                  `json:"batch_window_secs,omitempty"`
	BatchMaxSize             int                  `json:"batch_max_size,omitempty"`
	DispatchMode             domain.ExecutionMode `json:"dispatch_mode,omitempty"`
	Queue                    string               `json:"queue,omitempty"`
	CreatedBy                string               `json:"created_by,omitempty"`
	UpdatedBy                string               `json:"updated_by,omitempty"`
	CreatedAt                time.Time            `json:"created_at"`
	UpdatedAt                time.Time            `json:"updated_at"`
}

func newJob(v *domain.Job) *Job {
	if v == nil {
		return nil
	}
	return &Job{
		ID:                       v.ID,
		ProjectID:                v.ProjectID,
		GroupID:                  v.GroupID,
		Name:                     v.Name,
		Slug:                     v.Slug,
		Description:              v.Description,
		PayloadSchema:            v.PayloadSchema,
		Tags:                     v.Tags,
		EndpointURL:              v.EndpointURL,
		FallbackEndpointURL:      v.FallbackEndpointURL,
		MaxAttempts:              v.MaxAttempts,
		TimeoutSecs:              v.TimeoutSecs,
		MaxConcurrency:           v.MaxConcurrency,
		MaxConcurrencyPerKey:     v.MaxConcurrencyPerKey,
		RunWindowCron:            v.ExecutionWindowCron,
		Timezone:                 v.Timezone,
		RateLimitMax:             v.RateLimitMax,
		RateLimitWindowSecs:      v.RateLimitWindowSecs,
		DedupWindowSecs:          v.DedupWindowSecs,
		Enabled:                  v.Enabled,
		PausedAt:                 v.PausedAt,
		PauseReason:              v.PauseReason,
		WebhookURL:               v.WebhookURL,
		RunTTLSecs:               v.RunTTLSecs,
		RetryStrategy:            v.RetryStrategy,
		RetryDelaysSecs:          v.RetryDelaysSecs,
		RetryPolicy:              v.RetryPolicy,
		RunTimeoutSecs:           v.RunTimeoutSecs,
		RetryPriorityBoost:       v.RetryPriorityBoost,
		DeadLetterAlertThreshold: v.DLQAlertThreshold,
		QueueDepthAlertThreshold: v.QueueDepthAlertThreshold,
		PoisonPillThreshold:      v.PoisonPillThreshold,
		EnvironmentID:            v.EnvironmentID,
		DefaultRunMetadata:       v.DefaultRunMetadata,
		Version:                  v.Version,
		VersionID:                v.VersionID,
		VersionPolicy:            v.VersionPolicy,
		BackwardsCompatible:      v.BackwardsCompatible,
		ResultSchema:             v.ResultSchema,
		DebounceWindowSecs:       v.DebounceWindowSecs,
		BatchWindowSecs:          v.BatchWindowSecs,
		BatchMaxSize:             v.BatchMaxSize,
		DispatchMode:             v.ExecutionMode,
		Queue:                    v.Queue,
		CreatedBy:                v.CreatedBy,
		UpdatedBy:                v.UpdatedBy,
		CreatedAt:                v.CreatedAt,
		UpdatedAt:                v.UpdatedAt,
	}
}

// JobVersion is one version of a job as the API sends it.
type JobVersion struct {
	ID                  string            `json:"id"`
	JobID               string            `json:"job_id"`
	Version             int               `json:"version"`
	VersionID           string            `json:"version_id,omitempty"`
	BackwardsCompatible bool              `json:"backwards_compatible,omitempty"`
	Name                string            `json:"name"`
	Slug                string            `json:"slug"`
	Description         string            `json:"description,omitempty"`
	PayloadSchema       json.RawMessage   `json:"payload_schema,omitempty"`
	Tags                map[string]string `json:"tags,omitempty"`
	EndpointURL         string            `json:"endpoint_url"`
	FallbackEndpointURL string            `json:"fallback_endpoint_url,omitempty"`
	MaxAttempts         int               `json:"max_attempts"`
	TimeoutSecs         int               `json:"timeout_secs"`
	WebhookURL          string            `json:"webhook_url,omitempty"`
	RunTTLSecs          int               `json:"run_ttl_secs,omitempty"`
	CreatedAt           time.Time         `json:"created_at"`
}

func newJobVersion(v *domain.JobVersion) *JobVersion {
	if v == nil {
		return nil
	}
	return &JobVersion{
		ID:                  v.ID,
		JobID:               v.JobID,
		Version:             v.Version,
		VersionID:           v.VersionID,
		BackwardsCompatible: v.BackwardsCompatible,
		Name:                v.Name,
		Slug:                v.Slug,
		Description:         v.Description,
		PayloadSchema:       v.PayloadSchema,
		Tags:                v.Tags,
		EndpointURL:         v.EndpointURL,
		FallbackEndpointURL: v.FallbackEndpointURL,
		MaxAttempts:         v.MaxAttempts,
		TimeoutSecs:         v.TimeoutSecs,
		WebhookURL:          v.WebhookURL,
		RunTTLSecs:          v.RunTTLSecs,
		CreatedAt:           v.CreatedAt,
	}
}

// Project is a project as the API sends it.
type Project struct {
	ID string `json:"id"`
	// OrgID is the organization's external reference, the id the sign-in
	// service gave it. It is empty for a project in no organization.
	OrganizationID string `json:"organization_id"`
	Name           string `json:"name"`
	// Slug is unique among an organization's live projects.
	Slug string `json:"slug,omitempty"`
	// SuspendedAt is set while the project refuses new runs and writes.
	SuspendedAt *time.Time `json:"suspended_at,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

func newProject(v *domain.Project) *Project {
	if v == nil {
		return nil
	}
	return &Project{
		ID:             v.ID,
		OrganizationID: v.OrgID,
		Name:           v.Name,
		Slug:           v.Slug,
		SuspendedAt:    v.SuspendedAt,
		CreatedAt:      v.CreatedAt,
		UpdatedAt:      v.UpdatedAt,
	}
}

// APIKey is an API key as the API sends it: never the key, nor its hash.
type APIKey struct {
	ID                   string     `json:"id"`
	ProjectID            string     `json:"project_id"`
	OrganizationID       string     `json:"organization_id,omitempty"`
	Name                 string     `json:"name"`
	KeyPrefix            string     `json:"key_prefix"`
	Scopes               []string   `json:"scopes"`
	ExpiresAt            *time.Time `json:"expires_at,omitempty"`
	LastUsedAt           *time.Time `json:"last_used_at,omitempty"`
	CreatedAt            time.Time  `json:"created_at"`
	RevokedAt            *time.Time `json:"revoked_at,omitempty"`
	ReplacedByKeyID      string     `json:"replaced_by_key_id,omitempty"`
	GraceExpiresAt       *time.Time `json:"grace_expires_at,omitempty"`
	RateLimitRequests    int        `json:"rate_limit_requests,omitempty"`
	RateLimitWindowSecs  int        `json:"rate_limit_window_secs,omitempty"`
	EnvironmentID        string     `json:"environment_id,omitempty"`
	RotationIntervalDays *int       `json:"rotation_interval_days,omitempty"`
	NextRotationAt       *time.Time `json:"next_rotation_at,omitempty"`
	RotationWebhookURL   string     `json:"rotation_webhook_url,omitempty"`
}

func newAPIKey(v *domain.APIKey) *APIKey {
	if v == nil {
		return nil
	}
	return &APIKey{
		ID:                   v.ID,
		ProjectID:            v.ProjectID,
		OrganizationID:       v.OrgID,
		Name:                 v.Name,
		KeyPrefix:            v.KeyPrefix,
		Scopes:               v.Scopes,
		ExpiresAt:            v.ExpiresAt,
		LastUsedAt:           v.LastUsedAt,
		CreatedAt:            v.CreatedAt,
		RevokedAt:            v.RevokedAt,
		ReplacedByKeyID:      v.ReplacedByKeyID,
		GraceExpiresAt:       v.GraceExpiresAt,
		RateLimitRequests:    v.RateLimitRequests,
		RateLimitWindowSecs:  v.RateLimitWindowSecs,
		EnvironmentID:        v.EnvironmentID,
		RotationIntervalDays: v.RotationIntervalDays,
		NextRotationAt:       v.NextRotationAt,
		RotationWebhookURL:   v.RotationWebhookURL,
	}
}

// WebhookDelivery is a delivery to a webhook as the API sends it.
type WebhookDelivery struct {
	ID             string     `json:"id"`
	RunID          string     `json:"run_id,omitempty"`
	JobID          string     `json:"job_id,omitempty"`
	EventTriggerID string     `json:"event_trigger_id,omitempty"`
	SubscriptionID string     `json:"subscription_id,omitempty"`
	ProjectID      string     `json:"project_id,omitempty"`
	OrganizationID string     `json:"organization_id,omitempty"`
	WebhookURL     string     `json:"webhook_url"`
	RetryPolicy    string     `json:"webhook_retry_policy,omitempty"`
	Status         string     `json:"status"`
	Attempts       int        `json:"attempts"`
	MaxAttempts    int        `json:"max_attempts"`
	LastStatusCode *int       `json:"last_status_code,omitempty"`
	LastError      string     `json:"last_error,omitempty"`
	NextRetryAt    *time.Time `json:"next_retry_at,omitempty"`
	// WaitingFor says why a pending delivery is not due: WebhookWaitingForURLApproval, or empty.
	WaitingFor  string     `json:"waiting_for,omitempty"`
	DeliveredAt *time.Time `json:"delivered_at,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

func newWebhookDelivery(v *domain.WebhookDelivery) *WebhookDelivery {
	if v == nil {
		return nil
	}
	return &WebhookDelivery{
		ID:             v.ID,
		RunID:          v.RunID,
		JobID:          v.JobID,
		EventTriggerID: v.EventTriggerID,
		SubscriptionID: v.SubscriptionID,
		ProjectID:      v.ProjectID,
		OrganizationID: v.OrgID,
		WebhookURL:     v.WebhookURL,
		RetryPolicy:    v.RetryPolicy,
		Status:         v.Status,
		Attempts:       v.Attempts,
		MaxAttempts:    v.MaxAttempts,
		LastStatusCode: v.LastStatusCode,
		LastError:      v.LastError,
		NextRetryAt:    v.NextRetryAt,
		WaitingFor:     v.WaitingFor,
		DeliveredAt:    v.DeliveredAt,
		CreatedAt:      v.CreatedAt,
		UpdatedAt:      v.UpdatedAt,
	}
}

// LogDrain is a log drain as the API sends it. The values of its credentials never leave.
type LogDrain struct {
	ID          string            `json:"id"`
	ProjectID   string            `json:"project_id"`
	Name        string            `json:"name"`
	DrainType   string            `json:"drain_type"`
	EndpointURL string            `json:"endpoint_url"`
	AuthType    string            `json:"auth_type"`
	AuthConfig  map[string]string `json:"auth_config,omitempty"`
	LevelFilter []string          `json:"level_filter,omitempty"`
	Enabled     bool              `json:"enabled"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`

	Status domain.LogDrainState `json:"status" enum:"active,failing,stopped,disabled" doc:"active: on, and the last send did not fail. failing: on, and sends fail. stopped: Strait turned it off because it failed for 7 days; set enabled to true to turn it on again. disabled: a person turned it off."`
	// LastError never carries the endpoint's URL, an address it resolves to, or its answer's body.
	LastError    string     `json:"last_error,omitempty" doc:"Why the last refused or failed send did not succeed. It stays after the drain works again."`
	LastErrorAt  *time.Time `json:"last_error_at,omitempty"`
	FailingSince *time.Time `json:"failing_since,omitempty" doc:"When sends began to fail. Time the drain waited for Strait moves it forward."`
	StopsAt      *time.Time `json:"stops_at,omitempty" doc:"When Strait turns the drain off if it keeps failing."`
	StoppedAt    *time.Time `json:"stopped_at,omitempty" doc:"When Strait turned the drain off."`
}

// newLogDrain keeps the names of the credentials, so callers see which headers are configured, and hides the values.
func newLogDrain(d *domain.LogDrain) *LogDrain {
	if d == nil {
		return nil
	}
	return &LogDrain{
		ID: d.ID, ProjectID: d.ProjectID, Name: d.Name, DrainType: d.DrainType,
		EndpointURL: httputil.RedactURLForLog(d.EndpointURL), AuthType: d.AuthType,
		AuthConfig:  lo.MapValues(d.AuthConfig, func(string, string) string { return "***" }),
		LevelFilter: d.LevelFilter, Enabled: d.Enabled, CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt,
		Status: d.State, LastError: d.LastError, LastErrorAt: d.LastErrorAt, FailingSince: d.FailingSince,
		StopsAt: d.StopsAt, StoppedAt: d.StoppedAt,
	}
}
