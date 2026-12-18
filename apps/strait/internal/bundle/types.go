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
	WebhookSubscriptions []WebhookSubscriptionSpec `yaml:"webhook_subscriptions,omitempty" json:"webhook_subscriptions,omitempty"`
	Workflows            []WorkflowSpec            `yaml:"workflows,omitempty" json:"workflows,omitempty"`
}

// Count is the number of resources of every kind.
func (r *Resources) Count() int {
	return len(r.Jobs) + len(r.Pipelines) + len(r.Environments) + len(r.WebhookSubscriptions) + len(r.Workflows)
}

// JobSpec is a job in a bundle.
type JobSpec struct {
	Slug                string            `yaml:"slug" json:"slug"`
	Name                string            `yaml:"name" json:"name"`
	Description         string            `yaml:"description,omitempty" json:"description,omitempty"`
	EndpointURL         string            `yaml:"endpoint_url,omitempty" json:"endpoint_url,omitempty"`
	FallbackEndpointURL string            `yaml:"fallback_endpoint_url,omitempty" json:"fallback_endpoint_url,omitempty"`
	ExecutionMode       string            `yaml:"execution_mode,omitempty" json:"execution_mode,omitempty"`
	QueueName           string            `yaml:"queue_name,omitempty" json:"queue_name,omitempty"`
	MaxAttempts         int               `yaml:"max_attempts" json:"max_attempts"`
	TimeoutSecs         int               `yaml:"timeout_secs" json:"timeout_secs"`
	MaxConcurrency      int               `yaml:"max_concurrency,omitempty" json:"max_concurrency,omitempty"`
	Cron                string            `yaml:"cron,omitempty" json:"cron,omitempty"`
	Timezone            string            `yaml:"timezone,omitempty" json:"timezone,omitempty"`
	PayloadSchema       JSONValue         `yaml:"payload_schema,omitempty" json:"payload_schema,omitempty"`
	Tags                map[string]string `yaml:"tags,omitempty" json:"tags,omitempty"`
	RetryStrategy       string            `yaml:"retry_strategy,omitempty" json:"retry_strategy,omitempty"`
	// Enabled is nil when the bundle does not say, which means enabled. Read it with IsEnabled.
	Enabled         *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	WebhookURL      string `yaml:"webhook_url,omitempty" json:"webhook_url,omitempty"`
	EnvironmentSlug string `yaml:"environment_slug,omitempty" json:"environment_slug,omitempty"`
}

// IsEnabled reports whether the job takes runs. An omitted enabled means it does.
func (j *JobSpec) IsEnabled() bool { return j.Enabled == nil || *j.Enabled }

// PipelineSpec is a pipeline in a bundle.
type PipelineSpec struct {
	Slug        string `yaml:"slug" json:"slug"`
	Name        string `yaml:"name" json:"name"`
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
	// Enabled is nil when the bundle does not say, which means enabled. Read it with IsEnabled.
	Enabled           *bool              `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Cron              string             `yaml:"cron,omitempty" json:"cron,omitempty"`
	CronTimezone      string             `yaml:"cron_timezone,omitempty" json:"cron_timezone,omitempty"`
	MaxConcurrentRuns int                `yaml:"max_concurrent_runs,omitempty" json:"max_concurrent_runs,omitempty"`
	Steps             []PipelineStepSpec `yaml:"steps,omitempty" json:"steps,omitempty"`
}

// IsEnabled reports whether the pipeline takes runs. An omitted enabled means it does.
func (p *PipelineSpec) IsEnabled() bool { return p.Enabled == nil || *p.Enabled }

// PipelineStepSpec is a step of a pipeline in a bundle.
type PipelineStepSpec struct {
	StepRef   string   `yaml:"step_ref" json:"step_ref"`
	JobSlug   string   `yaml:"job_slug,omitempty" json:"job_slug,omitempty"`
	DependsOn []string `yaml:"depends_on,omitempty" json:"depends_on,omitempty"`
	Condition string   `yaml:"condition,omitempty" json:"condition,omitempty"`
	OnFailure string   `yaml:"on_failure,omitempty" json:"on_failure,omitempty"`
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
}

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
	// Fields are the fields an UPDATE changes.
	Fields []string `json:"fields,omitempty"`
	// NeedsValue are the fields that hold RedactedPlaceholder where the project has no value to
	// keep. An import never stores the placeholder, so someone has to set them.
	NeedsValue []string `json:"needs_value,omitempty"`
	// CurrentDigest and DesiredDigest name the content of the resource in the project, empty for a
	// CREATE, and in the bundle. Secrets are redacted before they are hashed.
	CurrentDigest string `json:"current_digest,omitempty"`
	DesiredDigest string `json:"desired_digest"`
	// CurrentURL is the full URL of the stored subscription this entry matched. A project has one
	// active subscription for each URL, so it names the row.
	CurrentURL domain.SecretValue `json:"-"`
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
