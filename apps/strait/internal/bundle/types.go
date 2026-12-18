package bundle

import (
	"time"

	"strait/internal/domain"
)

// Version is the current bundle format version.
const Version = "1"

// RedactedPlaceholder replaces sensitive values in exports.
const RedactedPlaceholder = "<REDACTED>"

// MaxResources is the most resources one bundle may hold.
const MaxResources = 1000

// Bundle is the portable configuration of one project.
type Bundle struct {
	Version         string    `yaml:"version" json:"version"`
	ExportedAt      time.Time `yaml:"exported_at" json:"exported_at"`
	SourceProjectID string    `yaml:"source_project_id" json:"source_project_id"`
	Resources       Resources `yaml:"resources" json:"resources"`
}

// Resources are the resources of a bundle, by kind.
type Resources struct {
	Jobs                 []JobSpec                 `yaml:"jobs,omitempty" json:"jobs,omitempty"`
	Pipelines            []PipelineSpec            `yaml:"pipelines,omitempty" json:"pipelines,omitempty"`
	Environments         []EnvironmentSpec         `yaml:"environments,omitempty" json:"environments,omitempty"`
	JobGroups            []JobGroupSpec            `yaml:"job_groups,omitempty" json:"job_groups,omitempty"`
	WebhookSubscriptions []WebhookSubscriptionSpec `yaml:"webhook_subscriptions,omitempty" json:"webhook_subscriptions,omitempty"`
	Workflows            []WorkflowSpec            `yaml:"workflows,omitempty" json:"workflows,omitempty"`
}

// Count is the number of resources of every kind.
func (r *Resources) Count() int {
	return len(r.Jobs) + len(r.Pipelines) + len(r.Environments) + len(r.JobGroups) + len(r.WebhookSubscriptions) + len(r.Workflows)
}

// JobSpec is a job in a bundle. A field has the name it has in a request, and an id is a slug.
type JobSpec struct {
	Slug            string `yaml:"slug" json:"slug"`
	Name            string `yaml:"name" json:"name"`
	Description     string `yaml:"description,omitempty" json:"description,omitempty"`
	EnvironmentSlug string `yaml:"environment_slug,omitempty" json:"environment_slug,omitempty"`
	GroupSlug       string `yaml:"group_slug,omitempty" json:"group_slug,omitempty"`
	// Enabled is nil when the bundle does not say, which means enabled. Read it with IsEnabled.
	Enabled             *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	ExecutionMode       string `yaml:"execution_mode,omitempty" json:"execution_mode,omitempty"`
	QueueName           string `yaml:"queue_name,omitempty" json:"queue_name,omitempty"`
	EndpointURL         string `yaml:"endpoint_url,omitempty" json:"endpoint_url,omitempty"`
	FallbackEndpointURL string `yaml:"fallback_endpoint_url,omitempty" json:"fallback_endpoint_url,omitempty"`
	WebhookURL          string `yaml:"webhook_url,omitempty" json:"webhook_url,omitempty"`
	// These two say that the job has the secret. The secret itself never travels.
	HasEndpointSigningSecret bool              `yaml:"has_endpoint_signing_secret,omitempty" json:"has_endpoint_signing_secret,omitempty"`
	HasWebhookSecret         bool              `yaml:"has_webhook_secret,omitempty" json:"has_webhook_secret,omitempty"`
	Cron                     string            `yaml:"cron,omitempty" json:"cron,omitempty"`
	CronOverlapPolicy        string            `yaml:"cron_overlap_policy,omitempty" json:"cron_overlap_policy,omitempty"`
	Timezone                 string            `yaml:"timezone,omitempty" json:"timezone,omitempty"`
	ExecutionWindowCron      string            `yaml:"execution_window_cron,omitempty" json:"execution_window_cron,omitempty"`
	PayloadSchema            JSONValue         `yaml:"payload_schema,omitempty" json:"payload_schema,omitempty"`
	ResultSchema             JSONValue         `yaml:"result_schema,omitempty" json:"result_schema,omitempty"`
	Tags                     map[string]string `yaml:"tags,omitempty" json:"tags,omitempty"`
	DefaultRunMetadata       map[string]string `yaml:"default_run_metadata,omitempty" json:"default_run_metadata,omitempty"`
	MaxAttempts              int               `yaml:"max_attempts" json:"max_attempts"`
	TimeoutSecs              int               `yaml:"timeout_secs" json:"timeout_secs"`
	RunTimeoutSecs           int               `yaml:"run_timeout_secs,omitempty" json:"run_timeout_secs,omitempty"`
	RunTTLSecs               int               `yaml:"run_ttl_secs,omitempty" json:"run_ttl_secs,omitempty"`
	RetryStrategy            string            `yaml:"retry_strategy,omitempty" json:"retry_strategy,omitempty"`
	RetryDelaysSecs          []int             `yaml:"retry_delays_secs,omitempty" json:"retry_delays_secs,omitempty"`
	RetryPolicy              *RetryPolicySpec  `yaml:"retry_policy,omitempty" json:"retry_policy,omitempty"`
	// RetryPriorityBoost is nil for the default, because 0 is a setting of its own.
	RetryPriorityBoost   *int   `yaml:"retry_priority_boost,omitempty" json:"retry_priority_boost,omitempty"`
	PoisonPillThreshold  *int   `yaml:"poison_pill_threshold,omitempty" json:"poison_pill_threshold,omitempty"`
	MaxConcurrency       int    `yaml:"max_concurrency,omitempty" json:"max_concurrency,omitempty"`
	MaxConcurrencyPerKey int    `yaml:"max_concurrency_per_key,omitempty" json:"max_concurrency_per_key,omitempty"`
	RateLimitMax         int    `yaml:"rate_limit_max,omitempty" json:"rate_limit_max,omitempty"`
	RateLimitWindowSecs  int    `yaml:"rate_limit_window_secs,omitempty" json:"rate_limit_window_secs,omitempty"`
	DedupWindowSecs      int    `yaml:"dedup_window_secs,omitempty" json:"dedup_window_secs,omitempty"`
	DebounceWindowSecs   int    `yaml:"debounce_window_secs,omitempty" json:"debounce_window_secs,omitempty"`
	BatchWindowSecs      int    `yaml:"batch_window_secs,omitempty" json:"batch_window_secs,omitempty"`
	BatchMaxSize         int    `yaml:"batch_max_size,omitempty" json:"batch_max_size,omitempty"`
	VersionPolicy        string `yaml:"version_policy,omitempty" json:"version_policy,omitempty"`
}

// IsEnabled reports whether the job takes runs. An omitted enabled means it does.
func (j *JobSpec) IsEnabled() bool { return j.Enabled == nil || *j.Enabled }

// RetryPolicySpec is the retry policy of a job, as domain.RetryPolicy has it.
type RetryPolicySpec struct {
	Backoff          string   `yaml:"backoff,omitempty" json:"backoff,omitempty"`
	InitialDelaySecs int      `yaml:"initial_delay_secs,omitempty" json:"initial_delay_secs,omitempty"`
	MaxDelaySecs     int      `yaml:"max_delay_secs,omitempty" json:"max_delay_secs,omitempty"`
	DelaysSecs       []int    `yaml:"delays_secs,omitempty" json:"delays_secs,omitempty"`
	JitterPct        *int     `yaml:"jitter_pct,omitempty" json:"jitter_pct,omitempty"`
	RetryOn          []string `yaml:"retry_on,omitempty" json:"retry_on,omitempty"`
	GiveUpAfterSecs  int      `yaml:"give_up_after_secs,omitempty" json:"give_up_after_secs,omitempty"`
	WindowCron       string   `yaml:"window_cron,omitempty" json:"window_cron,omitempty"`
	WindowTimezone   string   `yaml:"window_timezone,omitempty" json:"window_timezone,omitempty"`
}

// JobGroupSpec is a group of jobs in a bundle.
type JobGroupSpec struct {
	Slug        string `yaml:"slug" json:"slug"`
	Name        string `yaml:"name" json:"name"`
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
}

// PipelineSpec is a pipeline in a bundle.
type PipelineSpec struct {
	Slug            string `yaml:"slug" json:"slug"`
	Name            string `yaml:"name" json:"name"`
	Description     string `yaml:"description,omitempty" json:"description,omitempty"`
	EnvironmentSlug string `yaml:"environment_slug,omitempty" json:"environment_slug,omitempty"`
	// Enabled is nil when the bundle does not say, which means enabled. Read it with IsEnabled.
	Enabled           *bool              `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Tags              map[string]string  `yaml:"tags,omitempty" json:"tags,omitempty"`
	Cron              string             `yaml:"cron,omitempty" json:"cron,omitempty"`
	CronTimezone      string             `yaml:"cron_timezone,omitempty" json:"cron_timezone,omitempty"`
	CronOverlapPolicy string             `yaml:"cron_overlap_policy,omitempty" json:"cron_overlap_policy,omitempty"`
	TimeoutSecs       int                `yaml:"timeout_secs,omitempty" json:"timeout_secs,omitempty"`
	MaxConcurrentRuns int                `yaml:"max_concurrent_runs,omitempty" json:"max_concurrent_runs,omitempty"`
	MaxParallelSteps  int                `yaml:"max_parallel_steps,omitempty" json:"max_parallel_steps,omitempty"`
	UndoOnFailure     bool               `yaml:"undo_on_failure,omitempty" json:"undo_on_failure,omitempty"`
	VersionPolicy     string             `yaml:"version_policy,omitempty" json:"version_policy,omitempty"`
	Steps             []PipelineStepSpec `yaml:"steps,omitempty" json:"steps,omitempty"`
}

// IsEnabled reports whether the pipeline takes runs. An omitted enabled means it does.
func (p *PipelineSpec) IsEnabled() bool { return p.Enabled == nil || *p.Enabled }

// PipelineStepSpec is a step of a pipeline in a bundle.
type PipelineStepSpec struct {
	StepRef                   string    `yaml:"step_ref" json:"step_ref"`
	StepType                  string    `yaml:"step_type,omitempty" json:"step_type,omitempty"`
	DependsOn                 []string  `yaml:"depends_on,omitempty" json:"depends_on,omitempty"`
	Condition                 JSONValue `yaml:"condition,omitempty" json:"condition,omitempty"`
	OnFailure                 string    `yaml:"on_failure,omitempty" json:"on_failure,omitempty"`
	Payload                   JSONValue `yaml:"payload,omitempty" json:"payload,omitempty"`
	OutputTransform           string    `yaml:"output_transform,omitempty" json:"output_transform,omitempty"`
	JobSlug                   string    `yaml:"job_slug,omitempty" json:"job_slug,omitempty"`
	SubPipelineSlug           string    `yaml:"sub_pipeline_slug,omitempty" json:"sub_pipeline_slug,omitempty"`
	MaxNestingDepth           int       `yaml:"max_nesting_depth,omitempty" json:"max_nesting_depth,omitempty"`
	ApprovalTimeoutSecs       int       `yaml:"approval_timeout_secs,omitempty" json:"approval_timeout_secs,omitempty"`
	ApprovalApprovers         []string  `yaml:"approval_approvers,omitempty" json:"approval_approvers,omitempty"`
	EventKey                  string    `yaml:"event_key,omitempty" json:"event_key,omitempty"`
	EventTimeoutSecs          int       `yaml:"event_timeout_secs,omitempty" json:"event_timeout_secs,omitempty"`
	EventNotifyURL            string    `yaml:"event_notify_url,omitempty" json:"event_notify_url,omitempty"`
	EventFilterExpr           JSONValue `yaml:"event_filter_expr,omitempty" json:"event_filter_expr,omitempty"`
	EventEmitKey              string    `yaml:"event_emit_key,omitempty" json:"event_emit_key,omitempty"`
	SleepDurationSecs         int       `yaml:"sleep_duration_secs,omitempty" json:"sleep_duration_secs,omitempty"`
	RetryMaxAttempts          int       `yaml:"retry_max_attempts,omitempty" json:"retry_max_attempts,omitempty"`
	RetryBackoff              string    `yaml:"retry_backoff,omitempty" json:"retry_backoff,omitempty"`
	RetryInitialDelaySecs     int       `yaml:"retry_initial_delay_secs,omitempty" json:"retry_initial_delay_secs,omitempty"`
	RetryMaxDelaySecs         int       `yaml:"retry_max_delay_secs,omitempty" json:"retry_max_delay_secs,omitempty"`
	TimeoutSecsOverride       int       `yaml:"timeout_secs_override,omitempty" json:"timeout_secs_override,omitempty"`
	ExpectedDurationSecs      int       `yaml:"expected_duration_secs,omitempty" json:"expected_duration_secs,omitempty"`
	ConcurrencyKey            string    `yaml:"concurrency_key,omitempty" json:"concurrency_key,omitempty"`
	ResourceClass             string    `yaml:"resource_class,omitempty" json:"resource_class,omitempty"`
	CostGateThresholdMicrousd int64     `yaml:"cost_gate_threshold_microusd,omitempty" json:"cost_gate_threshold_microusd,omitempty"`
	CostGateTimeoutSecs       int       `yaml:"cost_gate_timeout_secs,omitempty" json:"cost_gate_timeout_secs,omitempty"`
	CostGateDefaultAction     string    `yaml:"cost_gate_default_action,omitempty" json:"cost_gate_default_action,omitempty"`
	StageNotifications        JSONValue `yaml:"stage_notifications,omitempty" json:"stage_notifications,omitempty"`
	CompensationJobSlug       string    `yaml:"compensation_job_slug,omitempty" json:"compensation_job_slug,omitempty"`
	CompensationTimeoutSecs   int       `yaml:"compensation_timeout_secs,omitempty" json:"compensation_timeout_secs,omitempty"`
}

// EnvironmentSpec is an environment in a bundle.
type EnvironmentSpec struct {
	Name       string            `yaml:"name" json:"name"`
	Slug       string            `yaml:"slug" json:"slug"`
	ParentSlug string            `yaml:"parent_slug,omitempty" json:"parent_slug,omitempty"`
	IsStandard bool              `yaml:"is_standard,omitempty" json:"is_standard,omitempty"`
	Variables  map[string]string `yaml:"variables,omitempty" json:"variables,omitempty"`
}

// WebhookSubscriptionSpec is a webhook subscription in a bundle.
type WebhookSubscriptionSpec struct {
	URL    string   `yaml:"url" json:"url"`
	Events []string `yaml:"events" json:"events"`
	// Active is nil when the bundle does not say, which means active. Read it with IsActive.
	Active *bool `yaml:"active,omitempty" json:"active,omitempty"`
}

// IsActive reports whether the subscription receives events. An omitted active means it does.
func (s *WebhookSubscriptionSpec) IsActive() bool { return s.Active == nil || *s.Active }

// WorkflowSpec records which code-first workflow a project ran. Its code stays in the customer's
// repository, so an import never creates or changes a workflow.
type WorkflowSpec struct {
	Slug            string `yaml:"slug" json:"slug"`
	EnvironmentSlug string `yaml:"environment_slug,omitempty" json:"environment_slug,omitempty"`
	CodeVersion     string `yaml:"code_version" json:"code_version"`
}

// DiffAction describes the action to take during import.
type DiffAction string

const (
	DiffCreate DiffAction = "CREATE"
	DiffUpdate DiffAction = "UPDATE"
	DiffSkip   DiffAction = "SKIP"
)

// DiffEntry is what an import would do to one resource of the bundle. It names fields and never
// holds a value.
type DiffEntry struct {
	ResourceType string `json:"resource_type"`
	// Path is where the resource is in the bundle, such as resources.jobs[2].
	Path string `json:"path"`
	// Slug is the redacted URL for a webhook subscription.
	Slug    string     `json:"slug"`
	Action  DiffAction `json:"action"`
	Details string     `json:"details,omitempty"`
	// Fields are the fields an UPDATE changes. A field of a step is steps.<step_ref>.<field>.
	Fields []string `json:"fields,omitempty"`
	// NeedsValue are the fields that hold RedactedPlaceholder where the project has no value to
	// keep, and the secrets the bundle says a job has and the project does not. An import never
	// stores the placeholder, so someone has to set them.
	NeedsValue []string `json:"needs_value,omitempty"`
	// CurrentDigest and DesiredDigest name the content of the resource in the project, empty for a
	// CREATE, and in the bundle. Secrets are redacted before they are hashed.
	CurrentDigest string `json:"current_digest,omitempty"`
	DesiredDigest string `json:"desired_digest"`
	// CurrentURL is the full URL of the stored subscription this entry matched: the active one with
	// this URL, of which a project has at most one, or else the newest.
	CurrentURL domain.SecretValue `json:"-"`

	// content is behind a pointer, so that printing an entry does not print it.
	content *entryContent
}

// ImportResult summarizes the outcome of an import operation.
type ImportResult struct {
	Created int         `json:"created"`
	Updated int         `json:"updated"`
	Skipped int         `json:"skipped"`
	Failed  int         `json:"failed"`
	Errors  []string    `json:"errors,omitempty"`
	Diff    []DiffEntry `json:"diff,omitempty"`
}
