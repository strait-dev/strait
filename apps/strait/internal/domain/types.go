package domain

import (
	"encoding/json"
	"time"
)

const (
	TriggerManual   = "manual"
	TriggerCron     = "cron"
	TriggerEvent    = "event"
	TriggerSpawn    = "spawn"
	TriggerPipeline = "pipeline"
	TriggerRetry    = "retry"
	TriggerDebounce = "debounce"
	TriggerReplay   = "replay"
)

const (
	WebhookEventRunCompleted = "run.completed"
	WebhookEventRunFailed    = "run.failed"
	WebhookEventRunTimedOut  = "run.timed_out"
	WebhookEventRunCanceled  = "run.canceled"

	WebhookEventUndoCompleted    = "undo.completed"
	WebhookEventUndoFailed       = "undo.failed"
	WebhookEventSLOBudgetWarning = "slo.budget_warning"

	WebhookEventApprovalRequested = "approval.requested"
	WebhookEventApprovalEscalated = "approval.escalated"
	WebhookEventApprovalApproved  = "approval.approved"
	WebhookEventApprovalRejected  = "approval.rejected"
	WebhookEventApprovalExpired   = "approval.expired"
	WebhookEventApprovalCanceled  = "approval.canceled"

	// WebhookEventWorkflowRunVersionHeld is a workflow run the hold policy paused because no endpoint or worker
	// runs its code version any more. It waits for that version to be registered again, or for a person.
	WebhookEventWorkflowRunVersionHeld = "run.version_held"

	// WebhookEventCleanupFailed is a cleanup run that ended and left a cleanup of its workflow run undone.
	WebhookEventCleanupFailed = "cleanup.failed"
)

const (
	ChannelTypeSlack     = "slack"
	ChannelTypeDiscord   = "discord"
	ChannelTypeWebhook   = "webhook"
	ChannelTypeEmail     = "email"
	ChannelTypePagerDuty = "pagerduty"
)

const (
	NotificationEventApprovalRequested = "approval.requested"
	NotificationEventApprovalReminder  = "approval.reminder"
	NotificationEventApprovalExpired   = "approval.expired"
	NotificationEventApprovalCompleted = "approval.completed"
	NotificationEventBudgetThreshold   = "budget.threshold_reached"
	NotificationEventCostAnomaly       = "cost.anomaly_detected"
	// NotificationEventJobAnomaly is a job whose duration or failure rate left its usual range.
	NotificationEventJobAnomaly = "job.anomaly_detected"
)

// NotificationChannel represents a configured notification destination for a project.
type NotificationChannel struct {
	ID          string          `json:"id"`
	ProjectID   string          `json:"project_id"`
	ChannelType string          `json:"channel_type"`
	Name        string          `json:"name"`
	Config      json.RawMessage `json:"config"`
	Enabled     bool            `json:"enabled"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	// EnvironmentID is the environment the channel is pinned to, empty for a
	// channel of the whole project.
	EnvironmentID string `json:"environment_id,omitempty"`
}

// Receives reports whether the channel is told of something that happened in
// environmentID, empty for something of the whole project. A pinned channel
// hears only of its own environment.
func (c NotificationChannel) Receives(environmentID string) bool {
	return c.EnvironmentID == "" || c.EnvironmentID == environmentID
}

// NotificationDelivery tracks a single notification delivery attempt.
type NotificationDelivery struct {
	ID          string          `json:"id"`
	ChannelID   string          `json:"channel_id"`
	ProjectID   string          `json:"project_id"`
	EventType   string          `json:"event_type"`
	Payload     json.RawMessage `json:"payload"`
	Status      string          `json:"status"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	LastError   string          `json:"last_error,omitempty"`
	NextRetryAt *time.Time      `json:"next_retry_at,omitempty"`
	DeliveredAt *time.Time      `json:"delivered_at,omitempty"`
	DedupeKey   string          `json:"-"`
	// Traceparent is the trace of the event the delivery announces, set by a claim.
	Traceparent string     `json:"-"`
	ClaimToken  string     `json:"-"`
	LeaseExpiry *time.Time `json:"-"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

type EventType string

const (
	EventLog         EventType = "log"
	EventStateChange EventType = "state_changed"
	EventError       EventType = "error"
	EventProgress    EventType = "progress"
	// EventAnnotation holds what the code of a run wrote about it, by key.
	EventAnnotation EventType = "annotation"
)

// Project represents a project in the Go service database.
type Project struct {
	ID string `json:"id"`
	// OrgID is the organization's external reference, the id the sign-in
	// service gave it. It is empty for a project in no organization.
	OrgID string `json:"org_id"`
	Name  string `json:"name"`
	// Slug is unique among an organization's live projects.
	Slug string `json:"slug,omitempty"`
	// SuspendedAt is set while the project refuses new runs and writes.
	SuspendedAt *time.Time `json:"suspended_at,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

// ProjectRole defines a named set of permissions within a project.
type ProjectRole struct {
	ID           string    `json:"id"`
	ProjectID    string    `json:"project_id"`
	Name         string    `json:"name"`
	Description  string    `json:"description,omitempty"`
	Permissions  []string  `json:"permissions"`
	ParentRoleID string    `json:"parent_role_id,omitempty"`
	IsSystem     bool      `json:"is_system"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// ProjectMemberRole links a user (from external auth) to a role within a project.
type ProjectMemberRole struct {
	ID        string    `json:"id"`
	ProjectID string    `json:"project_id"`
	UserID    string    `json:"user_id"`
	RoleID    string    `json:"role_id"`
	GrantedBy string    `json:"granted_by,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// ResourcePolicy grants specific actions on a specific resource to a user,
// overriding or extending their role-based permissions.
type ResourcePolicy struct {
	ID           string    `json:"id"`
	ProjectID    string    `json:"project_id"`
	ResourceType string    `json:"resource_type"`
	ResourceID   string    `json:"resource_id"`
	UserID       string    `json:"user_id"`
	Actions      []string  `json:"actions"`
	CreatedAt    time.Time `json:"created_at"`
}

// TagPolicy grants actions on resources matching tags (e.g. team=payments).
type TagPolicy struct {
	ID           string    `json:"id"`
	ProjectID    string    `json:"project_id"`
	ResourceType string    `json:"resource_type"`
	UserID       string    `json:"user_id"`
	TagKey       string    `json:"tag_key"`
	TagValue     string    `json:"tag_value,omitempty"`
	Actions      []string  `json:"actions"`
	CreatedAt    time.Time `json:"created_at"`
}

// KnownActor is a lightweight cache of user info from an external auth provider.
type KnownActor struct {
	ID        string    `json:"id"`
	Email     string    `json:"email,omitempty"`
	Name      string    `json:"name,omitempty"`
	AvatarURL string    `json:"avatar_url,omitempty"`
	SyncedAt  time.Time `json:"synced_at"`
}

// AuditEvent records a sensitive control-plane action. It is stored as an entry
// of its project's Record chain.
type AuditEvent struct {
	ID            string          `json:"id"`
	ProjectID     string          `json:"project_id"`
	EnvironmentID string          `json:"environment_id,omitempty" doc:"Environment of the action; empty for project-level entries"`
	Seq           int64           `json:"seq,omitempty" doc:"Position in the project's chain, starting at 1"`
	Kind          string          `json:"kind,omitempty" doc:"Entry kind: audit_event, action, decision or approval"`
	ActorID       string          `json:"actor_id"`
	ActorType     string          `json:"actor_type"`
	Action        string          `json:"action"`
	ResourceType  string          `json:"resource_type"`
	ResourceID    string          `json:"resource_id"`
	Details       json.RawMessage `json:"details,omitempty"`
	DataHash      string          `json:"data_hash,omitempty" doc:"SHA-256 of the full details, including any part cut by the size cap"`
	PreviousHash  string          `json:"previous_hash,omitempty" doc:"entry_hash of the entry before this one"`
	EntryHash     string          `json:"entry_hash,omitempty" doc:"SHA-256 over the entry and previous_hash"`
	Signature     string          `json:"signature,omitempty" doc:"HMAC-SHA256 of entry_hash under the chain's signing key"`
	CreatedAt     time.Time       `json:"created_at"`
	RemoteIP      string          `json:"remote_ip,omitempty" doc:"Client IP address that initiated the request"`
	UserAgent     string          `json:"user_agent,omitempty" doc:"HTTP User-Agent header (capped at 2048 chars)"`
	RequestID     string          `json:"request_id,omitempty" doc:"Unique request identifier for correlation"`
	TraceID       string          `json:"trace_id,omitempty" doc:"OpenTelemetry trace ID when available"`
	SchemaVersion uint16          `json:"schema_version,omitempty" doc:"Version of the form entry_hash covers"`
	// RotationEpoch is the epoch of the signing key. Epoch 0 is the first key.
	RotationEpoch int `json:"rotation_epoch,omitempty"`
	// HiddenFields names details fields, as dot-separated key paths, that are
	// stored as a keyed hash instead of their value. It is input only.
	HiddenFields []string `json:"-"`
}

// AuditEventSchemaVersionCurrent is the version of the entry form that new
// entries are hashed in.
const AuditEventSchemaVersionCurrent uint16 = 1

// AuditChainVerification is the result of verifying the HMAC chain
// integrity for a project's audit event log.
type AuditChainVerification struct {
	ProjectID     string `json:"project_id"`
	Valid         bool   `json:"valid"`
	EventsChecked int    `json:"events_checked"`
	FirstEventID  string `json:"first_event_id,omitempty"`
	LastEventID   string `json:"last_event_id,omitempty"`
	BrokenAtID    string `json:"broken_at_id,omitempty"`
	Error         string `json:"error,omitempty"`
	// ChainStart is the previous_hash of the first surviving entry. After a
	// retention trim it is the entry_hash of the last removed entry rather than
	// the zero hash.
	ChainStart string `json:"chain_start,omitempty"`
	// Incremental reports that the verification also recorded a checkpoint at
	// the end of a valid chain.
	Incremental bool `json:"incremental,omitempty"`
}

type Job struct {
	ID                   string            `json:"id"`
	ProjectID            string            `json:"project_id"`
	GroupID              string            `json:"group_id,omitempty"`
	Name                 string            `json:"name"`
	Slug                 string            `json:"slug"`
	Description          string            `json:"description,omitempty"`
	Cron                 string            `json:"cron,omitempty"`
	PayloadSchema        json.RawMessage   `json:"payload_schema,omitempty"`
	Tags                 map[string]string `json:"tags,omitempty"`
	EndpointURL          string            `json:"endpoint_url"`
	FallbackEndpointURL  string            `json:"fallback_endpoint_url,omitempty"`
	MaxAttempts          int               `json:"max_attempts"`
	TimeoutSecs          int               `json:"timeout_secs"`
	MaxConcurrency       int               `json:"max_concurrency,omitempty"`
	MaxConcurrencyPerKey int               `json:"max_concurrency_per_key,omitempty"`
	ExecutionWindowCron  string            `json:"run_window_cron,omitempty"`
	Timezone             string            `json:"timezone,omitempty"`
	RateLimitMax         int               `json:"rate_limit_max,omitempty"`
	RateLimitWindowSecs  int               `json:"rate_limit_window_secs,omitempty"`
	DedupWindowSecs      int               `json:"dedup_window_secs,omitempty"`
	Enabled              bool              `json:"enabled"`
	Paused               bool              `json:"paused"`
	PausedAt             *time.Time        `json:"paused_at,omitempty"`
	PauseReason          string            `json:"pause_reason,omitempty"`
	WebhookURL           string            `json:"webhook_url,omitempty"`
	WebhookSecret        string            `json:"-"`
	RunTTLSecs           int               `json:"run_ttl_secs,omitempty"`
	RetryStrategy        string            `json:"retry_strategy,omitempty"`
	RetryDelaysSecs      []int             `json:"retry_delays_secs,omitempty"`
	RetryPolicy          *RetryPolicy      `json:"retry_policy,omitempty"`
	// RunTimeoutSecs bounds the whole run, retries and waits included. Zero means no limit.
	RunTimeoutSecs           int               `json:"run_timeout_secs,omitempty"`
	RetryPriorityBoost       int               `json:"retry_priority_boost,omitempty"`
	DLQAlertThreshold        *int              `json:"dlq_alert_threshold,omitempty"`
	QueueDepthAlertThreshold *int              `json:"queue_depth_alert_threshold,omitempty"`
	PoisonPillThreshold      *int              `json:"poison_pill_threshold,omitempty"`
	EnvironmentID            string            `json:"environment_id,omitempty"`
	DefaultRunMetadata       map[string]string `json:"default_run_metadata,omitempty"`
	Version                  int               `json:"version"`
	VersionID                string            `json:"version_id,omitempty"`
	VersionPolicy            VersionPolicy     `json:"version_policy,omitempty" enum:"pin,latest,minor"`
	BackwardsCompatible      bool              `json:"backwards_compatible,omitempty"`
	CronOverlapPolicy        CronOverlapPolicy `json:"cron_overlap_policy,omitempty"`
	ResultSchema             json.RawMessage   `json:"result_schema,omitempty"`
	DebounceWindowSecs       int               `json:"debounce_window_secs,omitempty"`
	BatchWindowSecs          int               `json:"batch_window_secs,omitempty"`
	BatchMaxSize             int               `json:"batch_max_size,omitempty"`
	ExecutionMode            ExecutionMode     `json:"dispatch_mode,omitempty"`
	Queue                    string            `json:"queue,omitempty"`
	PreferredRegions         []string          `json:"-"`
	EndpointSigningSecret    string            `json:"-"`
	CreatedBy                string            `json:"created_by,omitempty"`
	UpdatedBy                string            `json:"updated_by,omitempty"`
	CreatedAt                time.Time         `json:"created_at"`
	UpdatedAt                time.Time         `json:"updated_at"`
	CacheVersion             int64             `json:"-"`
}

// DebouncePending represents a pending debounced trigger waiting to fire.
type DebouncePending struct {
	ID             string          `json:"id"`
	JobID          string          `json:"job_id"`
	ProjectID      string          `json:"project_id"`
	DebounceKey    string          `json:"debounce_key"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	Tags           json.RawMessage `json:"tags,omitempty"`
	Priority       int             `json:"priority"`
	ConcurrencyKey string          `json:"concurrency_key,omitempty"`
	TTLSecs        *int            `json:"ttl_secs,omitempty"`
	TriggeredBy    string          `json:"triggered_by"`
	CreatedBy      string          `json:"created_by,omitempty"`
	// FireAt is judged by the database clock. UpsertDebouncePending sets it from Window when that is not
	// zero: how long after the trigger it fires.
	FireAt    time.Time     `json:"fire_at"`
	Window    time.Duration `json:"-"`
	CreatedAt time.Time     `json:"created_at"`
	// Traceparent is the W3C traceparent of the last trigger, or empty. The run continues its trace.
	Traceparent string `json:"-"`
	// Asked is who sent this trigger (events.Asked), or nothing. UpsertDebouncePending writes it to an event, from
	// which the relay writes the trigger's entry in the Record. The pending row does not keep it.
	Asked json.RawMessage `json:"-"`
}

// BatchBufferItem represents a single trigger payload buffered for batch processing.
type BatchBufferItem struct {
	ID          string          `json:"id"`
	JobID       string          `json:"job_id"`
	ProjectID   string          `json:"project_id"`
	BatchKey    string          `json:"batch_key"`
	Payload     json.RawMessage `json:"payload"`
	Tags        json.RawMessage `json:"tags,omitempty"`
	Priority    int             `json:"priority"`
	TriggeredBy string          `json:"triggered_by"`
	CreatedBy   string          `json:"created_by,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	// Traceparent is the W3C traceparent of the trigger, or empty.
	Traceparent string `json:"-"`
	// Asked is who sent this trigger, as for a DebouncePending. The run of the batch then has none of its own.
	Asked json.RawMessage `json:"-"`
}

// RunState represents a mutable key-value entry scoped to a run.
type RunState struct {
	RunID     string          `json:"run_id"`
	StateKey  string          `json:"state_key"`
	Value     json.RawMessage `json:"value"`
	UpdatedAt time.Time       `json:"updated_at"`
}

// JobMemory represents a persistent key-value entry scoped to a job.
type JobMemory struct {
	ID           string          `json:"id"`
	JobID        string          `json:"job_id"`
	ProjectID    string          `json:"project_id"`
	MemoryKey    string          `json:"memory_key"`
	Value        json.RawMessage `json:"value"`
	SizeBytes    int             `json:"size_bytes"`
	TTLExpiresAt *time.Time      `json:"ttl_expires_at,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
}

type JobGroup struct {
	ID          string    `json:"id"`
	ProjectID   string    `json:"project_id"`
	Name        string    `json:"name"`
	Slug        string    `json:"slug"`
	Description string    `json:"description,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type Environment struct {
	ID         string `json:"id"`
	ProjectID  string `json:"project_id"`
	Name       string `json:"name"`
	Slug       string `json:"slug"`
	ParentID   string `json:"parent_id,omitempty"`
	IsStandard bool   `json:"is_standard"`
	// Variables is write input only: nil leaves the stored variables as they
	// are and a map replaces them. Reads leave it nil, so a value is opened
	// only where it is asked for.
	Variables map[string]string `json:"-"`
	// VariableKeys names the environment's own variables.
	VariableKeys []string `json:"variable_keys,omitempty"`
	// ArchivedAt is set while the environment refuses new runs.
	ArchivedAt *time.Time `json:"archived_at,omitempty"`
	// KMSKeyARN is the key that wraps this environment's data keys. Empty
	// means the deployment's default key.
	KMSKeyARN string    `json:"kms_key_arn,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// StandardEnvironmentSlugs are the environments every new project gets. They
// cannot be deleted.
var StandardEnvironmentSlugs = []string{"development", "staging", "production"}

// StandardEnvironmentNames maps slugs to display names.
var StandardEnvironmentNames = map[string]string{
	"development": "Development",
	"staging":     "Staging",
	"production":  "Production",
}

type JobDependency struct {
	ID             string    `json:"id"`
	JobID          string    `json:"job_id"`
	DependsOnJobID string    `json:"depends_on_job_id"`
	Condition      string    `json:"condition"`
	CreatedAt      time.Time `json:"created_at"`
	CacheVersion   int64     `json:"-"`
}

// JobSecret is one sealed value a job's dispatch carries.
type JobSecret struct {
	ID          string `json:"id"`
	ProjectID   string `json:"project_id"`
	JobID       string `json:"job_id,omitempty"`
	Environment string `json:"environment"`
	SecretKey   string `json:"secret_key"`
	// Value is the plain value: the input of a write, and the result of a read
	// that opens secrets. It is empty on every other read.
	Value SecretValue `json:"-"`
	// KeyVersion names the version of the wrapping key that sealed the value.
	KeyVersion string    `json:"key_version"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type JobRun struct {
	// Kind is what a run being created is a run of, whose id JobID then holds. Empty means a job. Of
	// the reads, only the queue's claim sets it.
	Kind      RunKind           `json:"-"`
	ID        string            `json:"id"`
	JobID     string            `json:"job_id"`
	ProjectID string            `json:"project_id"`
	Tags      map[string]string `json:"tags,omitempty"`
	// Status is omitted only by a value built without one, which no read from
	// the database does; the empty state cannot be encoded.
	Status  RunStateName    `json:"status,omitempty" required:"true" enum:"scheduled,queued,running,waiting,paused,completed,failed,timed_out,expired,canceled,dead_letter"`
	Attempt int             `json:"attempt"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	// PayloadRef and ResultRef take the place of Payload and Result when the value is kept in object
	// storage.
	PayloadRef *ValueRef         `json:"payload_ref,omitempty"`
	ResultRef  *ValueRef         `json:"result_ref,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	// TraceID is read from the trace context in Metadata; the API returns it and nothing stores it.
	TraceID       string        `json:"trace_id,omitempty" doc:"W3C trace id of the run. Every call Strait makes for the run carries it in traceparent. Absent when the run started with no trace."`
	Error         string        `json:"error,omitempty"`
	FailureReason FailureReason `json:"failure_reason,omitempty" enum:"job_error,system_error,crash,non_retryable,unreachable,code_changed"`
	TriggeredBy   string        `json:"triggered_by"`
	ScheduledAt   *time.Time    `json:"scheduled_at,omitempty"`
	StartedAt     *time.Time    `json:"started_at,omitempty"`
	FinishedAt    *time.Time    `json:"finished_at,omitempty"`
	HeartbeatAt   *time.Time    `json:"heartbeat_at,omitempty"`
	NextRetryAt   *time.Time    `json:"next_retry_at,omitempty"`
	// RetryingSince is when the first attempt that failed started. Nil until a retry.
	RetryingSince *time.Time `json:"retrying_since,omitempty"`
	// DeclaredError is the typed error the customer's code ended the last attempt with, if it
	// declared one.
	DeclaredError     *DeclaredError `json:"declared_error,omitempty"`
	ExpiresAt         *time.Time     `json:"expires_at,omitempty"`
	ParentRunID       string         `json:"parent_run_id,omitempty"`
	Priority          int            `json:"priority"`
	IdempotencyKey    string         `json:"idempotency_key,omitempty"`
	JobVersion        int            `json:"job_version"`
	JobVersionID      string         `json:"job_version_id,omitempty"`
	PipelineStepRunID string         `json:"pipeline_step_run_id,omitempty"`
	// MaxAttempts is the attempt budget stored on the run when it was created.
	MaxAttempts int `json:"max_attempts,omitempty"`
	// MaxAttemptsOverride sets MaxAttempts on a new run in place of the job's value.
	MaxAttemptsOverride int `json:"max_attempts_override,omitempty"`
	// DeadlineAt is the end of the run timeout, which spans retries and waits. A run past it
	// ends timed_out. Nil means the run has none.
	DeadlineAt *time.Time `json:"deadline_at,omitempty"`
	// RunTimeoutSecsOverride sets the run timeout of a new run in place of the job's value.
	RunTimeoutSecsOverride int `json:"run_timeout_secs_override,omitempty"`
	// TimeoutSecsOverride is the attempt timeout this run has in place of the job's, stored with
	// the run: the one its trigger asked for, or its pipeline step's. Zero means the job's. The
	// executor also raises it on a run it dispatches when adaptive timeouts give a longer
	// attempt, which is not stored.
	TimeoutSecsOverride   int             `json:"timeout_secs_override,omitempty"`
	RetryBackoff          string          `json:"retry_backoff,omitempty"`
	RetryInitialDelaySecs int             `json:"retry_initial_delay_secs,omitempty"`
	RetryMaxDelaySecs     int             `json:"retry_max_delay_secs,omitempty"`
	ExecutionTrace        *ExecutionTrace `json:"dispatch_trace,omitempty"`
	DebugMode             bool            `json:"debug_mode"`
	ContinuationOf        string          `json:"continuation_of,omitempty"`
	LineageDepth          int             `json:"lineage_depth"`
	CreatedBy             string          `json:"created_by,omitempty"`
	BatchID               string          `json:"bulk_operation_id,omitempty"`
	ConcurrencyKey        string          `json:"concurrency_key,omitempty"`
	ExecutionMode         ExecutionMode   `json:"dispatch_mode,omitempty"`
	QueueName             string          `json:"queue_name,omitempty"`
	// IsRollback is retained for historical run records; always false for new runs.
	IsRollback bool `json:"is_rollback,omitempty"`
	// ReplayOfRunID is set on a replay and names the run it was made from.
	ReplayOfRunID string `json:"replay_of_run_id,omitempty"`
	// VersionNamed marks a run being created on the version its caller chose, which
	// no job canary reroutes.
	VersionNamed bool `json:"-"`
	// JobEnvironmentID is the environment of the job as the maker of this new run read it. The queue
	// expects the run's route from it and checks that against the stored run, so a stale or a missing
	// value costs a round trip and never a wrong route. No read returns it.
	JobEnvironmentID string `json:"-"`
	// Asked is who asked for the run (events.Asked), or nothing for a run nobody asked for. Its created event carries
	// it, the relay writes the trigger's entry in the Record from it, and no read returns it.
	Asked     json.RawMessage `json:"-"`
	CreatedAt time.Time       `json:"created_at"`
	// ScheduleID and ScheduleName are the schedule that started the run. They stay when it is deleted.
	ScheduleID   string `json:"-"`
	ScheduleName string `json:"-"`
	CacheVersion int64  `json:"-"`
	// ClaimGeneration names the claim that handed this run to an executor. It
	// is zero for a run that was not read by a claim. A write made on behalf of
	// the claim is refused once the run has moved to a newer generation.
	ClaimGeneration int64 `json:"-"`
	// NoCostBudget is true when the claim that handed this run over found no cost budget of
	// its project, organization or job, so admitting it against budgets has nothing to read.
	// False says nothing: the run may not have come from a claim.
	NoCostBudget bool `json:"-"`
	// QueueWait is how long the run was ready before the claim that handed it over took it, on the
	// database's clock: since it was queued, became due or got room at its limit, whichever was
	// last. Zero for a run that was not read by a claim.
	QueueWait time.Duration `json:"-"`
	// Clock is one moment on both clocks, taken when the run was read. It is zero for a run whose
	// reader took none.
	Clock ClockSample `json:"-"`
	// WorkerRoute is the queue and environment the claim of a worker-mode run found it in. Only the queue's
	// claim sets it.
	WorkerRoute WorkerQueueRef `json:"-"`
}

// ClockSample is one moment on the clock of the database and on the clock of this process, which
// may be apart.
type ClockSample struct {
	Database, Process time.Time
}

// DatabaseTime turns at, a time on the clock of this process, into one on the clock of the
// database. A run without a clock sample gets at back.
func (r *JobRun) DatabaseTime(at time.Time) time.Time {
	if r == nil || r.Clock.Process.IsZero() {
		return at
	}
	return r.Clock.Database.Add(at.Sub(r.Clock.Process))
}

// FirstFailureStart is when the first attempt of the run that failed started, for a run whose
// current attempt failed at now. Both are on the clock of the database.
func (r *JobRun) FirstFailureStart(now time.Time) time.Time {
	switch {
	case r.RetryingSince != nil:
		return *r.RetryingSince
	case r.StartedAt != nil:
		return *r.StartedAt
	default:
		return now
	}
}

// TimeLeft is how long after now, a time of this process, the run timeout passes. It is false
// for a run without one.
func (r *JobRun) TimeLeft(now time.Time) (time.Duration, bool) {
	if r == nil || r.DeadlineAt == nil {
		return 0, false
	}
	return r.DeadlineAt.Sub(r.DatabaseTime(now)), true
}

// AttemptBudget is the number of attempts the run may make. Every stored run carries its own, so
// editing the job does not change it; jobMaxAttempts stands in for a run built without one.
func (r *JobRun) AttemptBudget(jobMaxAttempts int) int {
	if r != nil && r.MaxAttempts > 0 {
		return r.MaxAttempts
	}
	return max(jobMaxAttempts, 1)
}

// PastDeadline reports whether the run timeout has passed at now, a time of this process.
func (r *JobRun) PastDeadline(now time.Time) bool {
	left, bounded := r.TimeLeft(now)
	return bounded && left <= 0
}

// AttemptDeadline is when an attempt that starts at now and may take timeout is cut off, on the
// clock of this process, as now is. The run timeout ends it sooner.
func (r *JobRun) AttemptDeadline(now time.Time, timeout time.Duration) time.Time {
	if left, bounded := r.TimeLeft(now); bounded && left < timeout {
		return now.Add(left)
	}
	return now.Add(timeout)
}

type BatchOperation struct {
	ID           string     `json:"id"`
	ProjectID    string     `json:"project_id"`
	JobID        string     `json:"job_id"`
	ItemCount    int        `json:"item_count"`
	CreatedCount int        `json:"created_count"`
	CreatedBy    string     `json:"created_by,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
}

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

	LogDrainHealth //nolint:embeddedstructfieldcheck // The drain's own fields come first in the API's answer.
}

// LogDrainClaim is a drain's cursor leased to one worker, with its drain. The
// batch is the finished runs in the drain's feed after After, up to UpTo.
type LogDrainClaim struct {
	Drain LogDrain
	// Token names the lease. A write with a token that no longer holds it does
	// nothing.
	Token    string
	After    int64
	UpTo     int64
	Failures int
	// FailingFor is how long sends have failed since the last accepted batch, without the time the drain
	// waited for Strait.
	FailingFor time.Duration
	// Overdue says that the drain has worked for as long as runs are kept and the whole batch is older.
	Overdue bool
}

// LogDrainEvent is a run event of a claimed batch.
type LogDrainEvent struct {
	// Seq and FedAt are the feed row that put the event's run in the batch.
	Seq   int64
	FedAt time.Time
	Event RunEvent
	// EventID, EventSeq and EventVersion are of the outbox event that announced the run's end. The first two are
	// empty for a run fed before the feed kept them.
	EventID      string
	EventSeq     int64
	EventVersion int
}

// LogDrainSweep is what one sweep of the log drain feed did.
type LogDrainSweep struct {
	// Passed counts feed rows removed after every drain of their project had them.
	Passed int64
	// Expired counts the runs that drains which are off passed for their age, once for each drain.
	Expired int64
	// Behind counts the drains left with fed runs they have not received.
	Behind int64
}

// LogDrainDead is a batch of runs a drain gives up on: the cursor passes them
// and they are never sent.
type LogDrainDead struct {
	RunIDs []string
	// Reason is LogDrainDeadRefused when the endpoint rejected the events,
	// LogDrainDeadServerError when it answered a lone run with a server error for
	// longer than the backoff, and LogDrainDeadOverdue when the drain works but is
	// too far behind.
	Reason     string
	StatusCode int
	Events     int
}

// Reasons a log drain gives up on runs.
const (
	LogDrainDeadRefused     = "endpoint_refused"
	LogDrainDeadServerError = "server_error_outlasted_retries"
	LogDrainDeadOverdue     = "older_than_retention"
)

// LogDrainRetry gives a claimed cursor back without moving it.
type LogDrainRetry struct {
	// UpTo ends the batch the next claim sends again.
	UpTo     int64
	Failures int
	Delay    time.Duration
	Answer   LogDrainAnswer
}

type EventSource struct {
	ID                 string          `json:"id"`
	ProjectID          string          `json:"project_id"`
	Name               string          `json:"name"`
	Description        string          `json:"description,omitempty"`
	Schema             json.RawMessage `json:"schema,omitempty"`
	Enabled            bool            `json:"enabled"`
	SignatureHeader    string          `json:"signature_header,omitempty"`
	SignatureAlgorithm string          `json:"signature_algorithm,omitempty"`
	SignatureSecretEnc []byte          `json:"-"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
}

type EventSubscription struct {
	ID         string          `json:"id"`
	SourceID   string          `json:"source_id"`
	TargetType string          `json:"target_type"`
	TargetID   string          `json:"target_id"`
	FilterExpr json.RawMessage `json:"filter_expr,omitempty"`
	Enabled    bool            `json:"enabled"`
	// CreatedBy is who subscribed, for audit. The runs a subscription starts act
	// as the project through the subscription itself.
	CreatedBy string    `json:"created_by,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	// EnvironmentID is the environment of the job or pipeline the subscription
	// starts, empty for one of the whole project. A read fills it in.
	EnvironmentID string `json:"-"`
}

// InboundEvent is an event a source accepted.
type InboundEvent struct {
	ID        string
	ProjectID string
	SourceID  string
	// DedupeKey names the event to its sender. A second delivery with the same
	// key is the same event.
	DedupeKey  string
	Payload    json.RawMessage
	Outcomes   []InboundEventOutcome
	ReceivedAt time.Time
	// Senders is nil when one sender reached every target and every wait.
	Senders *EventSenders
}

// EventSenders says what the senders of one event did not reach, so that a later one that does can do it. It is never
// answered: it names things of other environments.
type EventSenders struct {
	// Due are the event triggers whose target no sender reached yet.
	Due []string `json:"due,omitempty"`
	// Waits has one entry for each sender's reach that had the event.
	Waits []EventWaitSender `json:"waits,omitempty"`
	// Signature names the verified signature the event was stored under.
	Signature string `json:"signature,omitempty"`
}

// EventWaitSender is what the first sender of one environment, or of the whole project, did for the waits it reaches.
type EventWaitSender struct {
	// EnvironmentID is empty for a sender that reaches every environment.
	EnvironmentID string `json:"environment_id,omitempty"`
	// Result is empty for a sender that had no key for the waits.
	Result InboundEventResult `json:"result,omitempty"`
	// Next is the last key of a page that left keys.
	Next string `json:"next,omitempty"`
}

// KeyEvent is an event for the waits on a key.
type KeyEvent struct {
	ID        string
	ProjectID string
	EventKey  string
	Payload   json.RawMessage
	Reach     EventReach
	SentBy    string
	// SendKey is the dedupe key of the send, empty for one without.
	SendKey string
}

// EventReach is which waits the sender of an event may end. It is stored with the event, whose waits
// are found after the sender has its answer.
type EventReach struct {
	// EnvironmentID is the one environment of the waits, or empty for waits in none. AnyEnvironment
	// lifts that.
	EnvironmentID  string
	AnyEnvironment bool
	// ExceptEnvironmentIDs are the environments AnyEnvironment leaves out, because an earlier sender of the same event
	// decided their waits.
	ExceptEnvironmentIDs []string
	// Jobs and Pipelines say whose waits it reaches: those of job runs and those of pipeline steps.
	Jobs      bool
	Pipelines bool
}

// InboundEventResult is what one target did with an event.
type InboundEventResult string

const (
	// InboundEventStarted means a run was created.
	InboundEventStarted InboundEventResult = "started"
	// InboundEventSent means the event is stored for the waits on its key, open now or opened later.
	InboundEventSent InboundEventResult = "sent"
	// InboundEventRejected means the event was dropped for this target and a
	// redelivery does not try it again.
	InboundEventRejected InboundEventResult = "rejected"
	// InboundEventFailed means an error kept the target from taking the event. A
	// redelivery tries it again.
	InboundEventFailed InboundEventResult = "failed"
)

// InboundEventOutcome is the result of an event for one subscription, or for the
// wait it was addressed to.
type InboundEventOutcome struct {
	SubscriptionID string             `json:"subscription_id,omitempty"`
	TargetType     string             `json:"target_type"`
	TargetID       string             `json:"target_id,omitempty"`
	Result         InboundEventResult `json:"result" enum:"started,sent,rejected,failed"`
	Reason         string             `json:"reason,omitempty"`
	RunID          string             `json:"run_id,omitempty"`
}

type RunEvent struct {
	ID        string          `json:"id"`
	RunID     string          `json:"run_id"`
	Type      EventType       `json:"type"`
	Level     string          `json:"level,omitempty"`
	Message   string          `json:"message"`
	Data      json.RawMessage `json:"data,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

type RunCheckpoint struct {
	ID        string          `json:"id"`
	RunID     string          `json:"run_id"`
	Sequence  int             `json:"sequence"`
	Source    string          `json:"source"`
	State     json.RawMessage `json:"state"`
	CreatedAt time.Time       `json:"created_at"`
}

// RunIteration represents a single iteration of an agent run.
type RunIteration struct {
	ID          string    `json:"id"`
	RunID       string    `json:"run_id"`
	Iteration   int       `json:"iteration"`
	Description string    `json:"description,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

type RunOutput struct {
	ID        string          `json:"id"`
	RunID     string          `json:"run_id"`
	OutputKey string          `json:"output_key"`
	Schema    json.RawMessage `json:"schema,omitempty"`
	Value     json.RawMessage `json:"value"`
	CreatedAt time.Time       `json:"created_at"`
}

// RunResourceSnapshot records a point-in-time resource utilization sample for a run.
type RunResourceSnapshot struct {
	ID             string    `json:"id"`
	RunID          string    `json:"run_id"`
	CPUPercent     float64   `json:"cpu_percent"`
	MemoryMB       float64   `json:"memory_mb"`
	MemoryLimitMB  float64   `json:"memory_limit_mb"`
	NetworkRxBytes int64     `json:"network_rx_bytes"`
	NetworkTxBytes int64     `json:"network_tx_bytes"`
	CreatedAt      time.Time `json:"created_at"`
}

// ExecutionTrace captures timing breakdown for a job run execution.
type ExecutionTrace struct {
	QueueWaitMs int64 `json:"queue_wait_ms"` // time from created_at to dequeue
	DequeueMs   int64 `json:"dequeue_ms"`    // time in dequeue operation
	ConnectMs   int64 `json:"connect_ms"`    // TCP + TLS connection time
	TtfbMs      int64 `json:"ttfb_ms"`       // time to first byte (after connect)
	TransferMs  int64 `json:"transfer_ms"`   // response body transfer time
	TotalMs     int64 `json:"total_ms"`      // total wall time from dequeue to terminal
	DispatchMs  int64 `json:"dispatch_ms"`   // HTTP roundtrip time (connect + ttfb + transfer)
}

type CircuitState string

const (
	CircuitStateClosed   CircuitState = "closed"
	CircuitStateOpen     CircuitState = "open"
	CircuitStateHalfOpen CircuitState = "half_open"
)

type EndpointCircuitState struct {
	EndpointURL         string       `json:"endpoint_url"`
	State               CircuitState `json:"state"`
	ConsecutiveFailures int          `json:"consecutive_failures"`
	OpenedAt            *time.Time   `json:"opened_at,omitempty"`
	HalfOpenUntil       *time.Time   `json:"half_open_until,omitempty"`
	UpdatedAt           time.Time    `json:"updated_at"`
	CreatedAt           time.Time    `json:"created_at"`
}

// EndpointHealthScore tracks continuous health scoring for an endpoint.
// Score ranges from 0-100 where:
//   - Score > 60: healthy (full concurrency)
//   - Score 30-60: degraded (throttled concurrency)
//   - Score < 30: unhealthy (blocked, equivalent to circuit open)
type EndpointHealthScore struct {
	EndpointURL   string    `json:"endpoint_url"`
	HealthScore   float64   `json:"health_score"`
	SuccessRate   float64   `json:"success_rate"`
	TimeoutRate   float64   `json:"timeout_rate"`
	ErrorRate     float64   `json:"error_rate"`
	LatencyScore  float64   `json:"latency_score"`
	TotalRequests int64     `json:"total_requests"`
	LastLatencyMs float64   `json:"last_latency_ms"`
	UpdatedAt     time.Time `json:"updated_at"`
	CreatedAt     time.Time `json:"created_at"`
}

const (
	// EndpointUnhealthyScore is the health score below which an endpoint's gate
	// is closed.
	EndpointUnhealthyScore = 30.0
	// EndpointProbeCooldown is how often a closed gate lets one call through to
	// see whether the endpoint has recovered.
	EndpointProbeCooldown = time.Minute
)

// endpointDegradedScore is the highest health score still called degraded.
const endpointDegradedScore = 60

// HealthLevel returns the health classification for the endpoint.
func (h *EndpointHealthScore) HealthLevel() string {
	if h.HealthScore < EndpointUnhealthyScore {
		return "unhealthy"
	} else if h.HealthScore <= endpointDegradedScore {
		return "degraded"
	}
	return "healthy"
}

type WebhookDelivery struct {
	ID             string          `json:"id"`
	RunID          string          `json:"run_id,omitempty"`
	JobID          string          `json:"job_id,omitempty"`
	EventTriggerID string          `json:"event_trigger_id,omitempty"`
	SubscriptionID string          `json:"subscription_id,omitempty"`
	ProjectID      string          `json:"project_id,omitempty"`
	OrgID          string          `json:"org_id,omitempty"`
	WebhookURL     string          `json:"webhook_url"`
	WebhookSecret  string          `json:"-"`
	Payload        json.RawMessage `json:"-"`
	DedupeKey      string          `json:"-"`
	// EventID is the outbox event the delivery announces, empty when no event
	// produced it.
	EventID string `json:"-"`
	// Traceparent is the trace of the event the delivery announces, or of its run, set by a claim.
	Traceparent    string `json:"-"`
	RetryPolicy    string `json:"webhook_retry_policy,omitempty"`
	Status         string `json:"status"`
	Attempts       int    `json:"attempts"`
	MaxAttempts    int    `json:"max_attempts"`
	LastStatusCode *int   `json:"last_status_code,omitempty"`
	LastError      string `json:"last_error,omitempty"`
	// LastResponseBody is the start of what the endpoint answered the last time it did, set by an
	// attempt and nil when it got no answer. No read of a delivery fills it.
	LastResponseBody *string    `json:"-"`
	NextRetryAt      *time.Time `json:"next_retry_at,omitempty"`
	// WaitingFor says why a pending delivery is not due: WebhookWaitingForURLApproval, or empty.
	WaitingFor     string     `json:"waiting_for,omitempty"`
	DeliveredAt    *time.Time `json:"delivered_at,omitempty"`
	ClaimToken     string     `json:"-"`
	LeaseExpiresAt *time.Time `json:"-"`
	// EndpointHost is the host a claim counted this delivery against.
	EndpointHost string `json:"-"`
	// FromHostWalk is set by a claim that found this delivery only by walking
	// the hosts, past the oldest rows.
	FromHostWalk bool      `json:"-"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// WebhookClaim bounds one claim of due deliveries to what the claiming node can
// start at once.
type WebhookClaim struct {
	Limit    int            // free delivery slots
	Reserved int            // of those, slots a host may take only when it holds none, one each
	PerHost  int            // most deliveries the node holds for one endpoint host
	InFlight map[string]int // deliveries the node already holds, by host
	Lease    time.Duration
	// Start is where a claim that has to look past the oldest rows begins its
	// walk over the hosts. A node draws it at random for each claim, so every
	// host is visited in turn.
	Start int64
}

type WebhookSubscription struct {
	ID         string   `json:"id"`
	ProjectID  string   `json:"project_id"`
	WebhookURL string   `json:"webhook_url"`
	EventTypes []string `json:"event_types"`
	// Kinds are the kinds of run whose run.* events the subscription gets, and nil for every kind.
	Kinds []RunKind `json:"kinds" enum:"job,workflow,pipeline" doc:"The kinds of run whose events the subscription gets. Empty is every kind."`
	// TopLevelOnly leaves out the run.* events of runs that another run started.
	TopLevelOnly         bool       `json:"top_level_only" doc:"Leaves out the events of runs that another run started."`
	Secret               string     `json:"-"`
	PreviousSecret       string     `json:"-"`
	SecretGraceExpiresAt *time.Time `json:"-"`
	Active               bool       `json:"active"`
	CreatedAt            time.Time  `json:"created_at"`
}

// APIKeyPrefixLen is the number of leading characters of a raw API key
// that we store as the public, non-secret prefix on every APIKey row. The
// prefix is what we surface in the UI and audit logs so an operator can
// recognize which key fired without revealing the secret. The value is the
// length of the literal "strait_" tag plus the first 5 hex characters of
// the random body: short enough to be unguessable, long enough to be
// visually distinguishable across thousands of keys per org.
//
// Every site that mints or stamps a key prefix must slice the raw key with
// this constant. Drift between mint sites (api, scheduler, testutil) would
// silently produce inconsistent prefixes that fail UI lookups.
const APIKeyPrefixLen = 12

// APIKeyRetention is how long a revoked or expired key is kept, for the audit
// of what it was, before it is deleted.
const APIKeyRetention = 90 * 24 * time.Hour

// APIKey represents a per-project or org-scoped API key for authentication.
type APIKey struct {
	ID                    string     `json:"id"`
	ProjectID             string     `json:"project_id"`
	OrgID                 string     `json:"org_id,omitempty"`
	Name                  string     `json:"name"`
	KeyHash               string     `json:"-"`
	KeyPrefix             string     `json:"key_prefix"`
	Scopes                []string   `json:"scopes"`
	ExpiresAt             *time.Time `json:"expires_at,omitempty"`
	LastUsedAt            *time.Time `json:"last_used_at,omitempty"`
	CreatedAt             time.Time  `json:"created_at"`
	RevokedAt             *time.Time `json:"revoked_at,omitempty"`
	ReplacedByKeyID       string     `json:"replaced_by_key_id,omitempty"`
	GraceExpiresAt        *time.Time `json:"grace_expires_at,omitempty"`
	RateLimitRequests     int        `json:"rate_limit_requests,omitempty"`
	RateLimitWindowSecs   int        `json:"rate_limit_window_secs,omitempty"`
	EnvironmentID         string     `json:"environment_id,omitempty"`
	RotationIntervalDays  *int       `json:"rotation_interval_days,omitempty"`
	NextRotationAt        *time.Time `json:"next_rotation_at,omitempty"`
	RotationWebhookURL    string     `json:"rotation_webhook_url,omitempty"`
	RotationWebhookSecret []byte     `json:"-"`
	CacheVersion          int64      `json:"-"`
}

type JobVersion struct {
	ID                  string            `json:"id"`
	JobID               string            `json:"job_id"`
	Version             int               `json:"version"`
	VersionID           string            `json:"version_id,omitempty"`
	BackwardsCompatible bool              `json:"backwards_compatible,omitempty"`
	Name                string            `json:"name"`
	Slug                string            `json:"slug"`
	Description         string            `json:"description,omitempty"`
	Cron                string            `json:"cron,omitempty"`
	PayloadSchema       json.RawMessage   `json:"payload_schema,omitempty"`
	Tags                map[string]string `json:"tags,omitempty"`
	EndpointURL         string            `json:"endpoint_url"`
	FallbackEndpointURL string            `json:"fallback_endpoint_url,omitempty"`
	MaxAttempts         int               `json:"max_attempts"`
	TimeoutSecs         int               `json:"timeout_secs"`
	WebhookURL          string            `json:"webhook_url,omitempty"`
	WebhookSecret       string            `json:"-"`
	RunTTLSecs          int               `json:"run_ttl_secs,omitempty"`
	CreatedAt           time.Time         `json:"created_at"`
}

// PipelineVersion is one published definition of a pipeline. It never changes.
type PipelineVersion struct {
	ID                string            `json:"id"`
	PipelineID        string            `json:"pipeline_id"`
	Version           int               `json:"version"`
	ProjectID         string            `json:"project_id"`
	Name              string            `json:"name"`
	Slug              string            `json:"slug"`
	Description       string            `json:"description,omitempty"`
	Enabled           bool              `json:"enabled"`
	TimeoutSecs       int               `json:"timeout_secs"`
	MaxConcurrentRuns int               `json:"max_concurrent_runs"`
	MaxParallelSteps  int               `json:"max_parallel_steps"`
	Cron              string            `json:"cron,omitempty"`
	CronTimezone      string            `json:"cron_timezone,omitempty"`
	CronOverlapPolicy CronOverlapPolicy `json:"cron_overlap_policy"`
	UndoOnFailure     bool              `json:"undo_on_failure,omitempty"`
	VersionID         string            `json:"version_id,omitempty"`
	CreatedBy         string            `json:"created_by,omitempty"`
	UpdatedBy         string            `json:"updated_by,omitempty"`
	CreatedAt         time.Time         `json:"created_at"`
}

type PipelinePolicy struct {
	ID                       string    `json:"id"`
	ProjectID                string    `json:"project_id"`
	MaxFanOut                int       `json:"max_fan_out"`
	MaxDepth                 int       `json:"max_depth"`
	ForbiddenStepTypes       []string  `json:"forbidden_step_types,omitempty"`
	RequireApprovalForDeploy bool      `json:"require_approval_for_deploy"`
	CreatedAt                time.Time `json:"created_at"`
	UpdatedAt                time.Time `json:"updated_at"`
}

type DeploymentVersionStatus string

const (
	DeploymentVersionStatusDraft     DeploymentVersionStatus = "draft"
	DeploymentVersionStatusFinalized DeploymentVersionStatus = "finalized"
	DeploymentVersionStatusPromoted  DeploymentVersionStatus = "promoted"
)

func (s DeploymentVersionStatus) IsValid() bool {
	switch s {
	case DeploymentVersionStatusDraft, DeploymentVersionStatusFinalized, DeploymentVersionStatusPromoted:
		return true
	default:
		return false
	}
}

// DeploymentManifestFormat says what the manifest of a deployment is.
type DeploymentManifestFormat string

const (
	// DeploymentManifestJSON is any JSON document. Strait keeps it and never reads it.
	DeploymentManifestJSON DeploymentManifestFormat = "json"
	// DeploymentManifestBundle is the configuration of the project, which a promote applies.
	DeploymentManifestBundle DeploymentManifestFormat = "bundle"
)

func (f DeploymentManifestFormat) IsValid() bool {
	return f == DeploymentManifestJSON || f == DeploymentManifestBundle
}

type DeploymentVersion struct {
	ID             string                   `json:"id"`
	ProjectID      string                   `json:"project_id"`
	Environment    string                   `json:"environment"`
	Runtime        string                   `json:"runtime"`
	ArtifactURI    string                   `json:"artifact_uri"`
	Manifest       json.RawMessage          `json:"manifest,omitempty"`
	ManifestFormat DeploymentManifestFormat `json:"manifest_format" enum:"json,bundle"`
	// ManifestChecksum is made by the server. Checksum is the caller's own, of the artifact.
	ManifestChecksum string                  `json:"manifest_checksum"`
	Checksum         string                  `json:"checksum,omitempty"`
	Status           DeploymentVersionStatus `json:"status"`
	Strategy         DeploymentStrategy      `json:"strategy"`
	CanaryPercent    *int                    `json:"canary_percent,omitempty"`
	CanaryDuration   *time.Duration          `json:"canary_duration,omitempty"`
	FinalizedAt      *time.Time              `json:"finalized_at,omitempty"`
	PromotedAt       *time.Time              `json:"promoted_at,omitempty"`
	// ReplacedDeployment was active when this one was promoted: a rollback from this one goes there. A rollback
	// to this one does not change it.
	ReplacedDeployment string `json:"replaced_deployment_id,omitempty"`
	// RollbackFromDeployment was active when a rollback went to this one.
	RollbackFromDeployment string    `json:"rollback_from_deployment_id,omitempty"`
	CreatedBy              string    `json:"created_by,omitempty"`
	UpdatedBy              string    `json:"updated_by,omitempty"`
	CreatedAt              time.Time `json:"created_at"`
	UpdatedAt              time.Time `json:"updated_at"`
}

// PipelineRunStatus represents the status of a pipeline run.
type PipelineRunStatus string

const (
	WfStatusRunning   PipelineRunStatus = "running"
	WfStatusPaused    PipelineRunStatus = "paused"
	WfStatusCompleted PipelineRunStatus = "completed"
	WfStatusFailed    PipelineRunStatus = "failed"
	WfStatusTimedOut  PipelineRunStatus = "timed_out"
	WfStatusCanceled  PipelineRunStatus = "canceled"
)

// Undoable reports whether a pipeline run that ended with s can be undone. A completed run has
// nothing to take back, and one that is not over still does its work.
func (s PipelineRunStatus) Undoable() bool {
	return s == WfStatusFailed || s == WfStatusTimedOut || s == WfStatusCanceled
}

func (s PipelineRunStatus) IsTerminal() bool {
	switch s {
	case WfStatusCompleted, WfStatusFailed, WfStatusTimedOut, WfStatusCanceled:
		return true
	default:
		return false
	}
}

func (s PipelineRunStatus) IsValid() bool {
	switch s {
	case WfStatusRunning, WfStatusPaused, WfStatusCompleted, WfStatusFailed, WfStatusTimedOut, WfStatusCanceled:
		return true
	default:
		return false
	}
}

// StepRunStatus represents the status of a pipeline step run.
type StepRunStatus string

const (
	StepPending   StepRunStatus = "pending"
	StepWaiting   StepRunStatus = "waiting"
	StepRunning   StepRunStatus = "running"
	StepCompleted StepRunStatus = "completed"
	StepFailed    StepRunStatus = "failed"
	StepSkipped   StepRunStatus = "skipped"
	StepCanceled  StepRunStatus = "canceled"
)

func (s StepRunStatus) IsTerminal() bool {
	switch s {
	case StepCompleted, StepFailed, StepSkipped, StepCanceled:
		return true
	default:
		return false
	}
}

// FailurePolicy determines what happens when a pipeline step fails.
type FailurePolicy string

const (
	FailPipeline   FailurePolicy = "fail_pipeline"
	SkipDependents FailurePolicy = "skip_dependents"
	Continue       FailurePolicy = "continue"
)

type PipelineStepType string

const (
	PipelineStepTypeJob          PipelineStepType = "job"
	PipelineStepTypeApproval     PipelineStepType = "approval"
	PipelineStepTypeSubPipeline  PipelineStepType = "sub_pipeline"
	PipelineStepTypeWaitForEvent PipelineStepType = "wait_for_event"
	PipelineStepTypeSleep        PipelineStepType = "sleep"
)

// EventTriggerStatus constants for event triggers.
const (
	EventTriggerStatusWaiting  = "waiting"
	EventTriggerStatusReceived = "received"
	EventTriggerStatusTimedOut = "timed_out"
	EventTriggerStatusCanceled = "canceled"
)

// EventTriggerStatuses are the states a wait may have.
func EventTriggerStatuses() []string {
	return []string{EventTriggerStatusWaiting, EventTriggerStatusReceived, EventTriggerStatusTimedOut, EventTriggerStatusCanceled}
}

// Event trigger source types.
const (
	EventSourcePipelineStep = "pipeline_step"
	EventSourceJobRun       = "job_run"
	EventSourceWorkflowRun  = "workflow_run"
)

// Trigger type constants.
const (
	TriggerTypeEvent = "event"
	TriggerTypeSleep = "sleep"
)

// SpawnAwaitEventKeyPrefix starts the event key a run waits on for a child it spawned,
// followed by the child's run ID. Such a wait ends when the run is queued again.
const SpawnAwaitEventKeyPrefix = "spawn-await:"

// DefaultEventTimeoutSecs is the default timeout for wait_for_event steps (1 hour).
const DefaultEventTimeoutSecs = 3600

// DefaultSleepDurationSecs is the default duration for sleep steps (1 minute).
const DefaultSleepDurationSecs = 60

// MaxSleepDurationSecs is the upper bound enforced on sleep steps (30 days).
// Sleep steps create durable trigger rows; allowing unbounded durations lets a
// pipeline definition pin rows and pipeline runs for years.
const MaxSleepDurationSecs = 2_592_000

// MaxEventTimeoutSecs is the upper bound enforced on wait_for_event step
// timeouts (30 days). Without a cap, a pipeline author can pin a step in
// 'waiting' for ~68 years (INT_MAX seconds), creating a permanently
// occupied event_trigger row and an orphaned pipeline_run that the reaper
// will never clean up, a slow-burn resource exhaustion vector.
const MaxEventTimeoutSecs = 2_592_000

// SLO metric types.
const (
	SLOMetricSuccessRate    = "success_rate"
	SLOMetricP95LatencySecs = "p95_latency_secs"
	SLOMetricP99LatencySecs = "p99_latency_secs"
)

// JobSLO defines a service level objective for a job.
type JobSLO struct {
	ID          string    `json:"id"`
	JobID       string    `json:"job_id"`
	ProjectID   string    `json:"project_id"`
	Metric      string    `json:"metric"`
	Target      float64   `json:"target"`
	WindowHours int       `json:"window_hours"`
	CreatedAt   time.Time `json:"created_at"`
	// EvaluationHours is the window capped by how long the project keeps
	// finished runs. The listings the evaluator reads set it.
	EvaluationHours int `json:"-"`
}

// Window is the span of runs an evaluation looks back over.
func (s JobSLO) Window() time.Duration {
	hours := s.WindowHours
	if s.EvaluationHours > 0 {
		hours = min(hours, s.EvaluationHours)
	}
	return time.Duration(hours) * time.Hour
}

// JobSLOEvaluation records a point-in-time evaluation of an SLO.
type JobSLOEvaluation struct {
	ID              string    `json:"id"`
	SLOID           string    `json:"slo_id"`
	CurrentValue    float64   `json:"current_value"`
	BudgetRemaining float64   `json:"budget_remaining"`
	EvaluatedAt     time.Time `json:"evaluated_at"`
}

// JobSLOStatus combines an SLO with its latest evaluation.
type JobSLOStatus struct {
	JobSLO

	CurrentValue    *float64   `json:"current_value,omitempty"`
	BudgetRemaining *float64   `json:"budget_remaining,omitempty"`
	EvaluatedAt     *time.Time `json:"evaluated_at,omitempty"`
}

const (
	WebhookStatusPending   = "pending"
	WebhookStatusDelivered = "delivered"
	WebhookStatusFailed    = "failed"
	WebhookStatusDead      = "dead"
	// WebhookStatusCanceled is a delivery that was not sent because its subscription was deleted, or was off when it
	// was to be sent. Its last error says which. A replay sends it again once the subscription is on.
	WebhookStatusCanceled = "canceled"
)

// WebhookStatuses is every status a webhook delivery can have.
func WebhookStatuses() []string {
	return []string{
		WebhookStatusPending, WebhookStatusDelivered, WebhookStatusFailed, WebhookStatusDead, WebhookStatusCanceled,
	}
}

// WebhookWaitingForURLApproval is a delivery whose URL no project admin has approved yet.
const WebhookWaitingForURLApproval = "url_approval"

// MaxWebhookSubscriptionsPerProject is how many active webhook subscriptions a project may have.
const MaxWebhookSubscriptionsPerProject = 100

// MaxStoredWebhookResponseBytes is how much of an endpoint's answer a delivery keeps.
const MaxStoredWebhookResponseBytes = 2048

const (
	WebhookRetryPolicyExponential = "exponential"
	WebhookRetryPolicyLinear      = "linear"
	WebhookRetryPolicyFixed       = "fixed"
)

// VersionPolicy controls how queued runs handle new job/pipeline deployments.
type VersionPolicy string

const (
	VersionPolicyPin    VersionPolicy = "pin"
	VersionPolicyLatest VersionPolicy = "latest"
	VersionPolicyMinor  VersionPolicy = "minor"
)

func (p VersionPolicy) IsValid() bool {
	switch p {
	case VersionPolicyPin, VersionPolicyLatest, VersionPolicyMinor:
		return true
	default:
		return false
	}
}

// ExecutionMode determines how a job run is dispatched.
type ExecutionMode string

const (
	ExecutionModeHTTP   ExecutionMode = "http"
	ExecutionModeWorker ExecutionMode = "worker"
)

// WorkerQueueRef identifies a connected worker queue scope. ProjectID is
// required so worker-mode dequeue never claims another tenant's queued runs.
// Empty EnvironmentID means the worker is project-wide for that queue.
type WorkerQueueRef struct {
	ProjectID     string
	QueueName     string
	EnvironmentID string
}

// WorkerQueueAvailability describes the worker queues that can accept runs
// on this replica and the total number of currently available worker slots.
type WorkerQueueAvailability struct {
	Queues         []WorkerQueueRef
	SlotsAvailable int
	// Free is the open slots of the workers registered for each of Queues. A worker that serves several
	// counts in full for each, so the sum can be more than SlotsAvailable. Nil when only the total is known.
	Free map[WorkerQueueRef]int
}

// Room is how many runs of the queue in ref's environment the workers can take now.
func (a *WorkerQueueAvailability) Room(ref WorkerQueueRef) int {
	if a.Free == nil {
		return max(a.SlotsAvailable, 0)
	}
	free := a.Free[ref]
	if ref.EnvironmentID != "" {
		ref.EnvironmentID = ""
		free += a.Free[ref]
	}
	return max(min(free, a.SlotsAvailable), 0)
}

// Take counts n slots as used by runs of the queue in ref's environment, those of the workers of that
// environment first. It changes Free.
func (a *WorkerQueueAvailability) Take(ref WorkerQueueRef, n int) {
	a.SlotsAvailable -= n
	if a.Free == nil {
		return
	}
	own := min(n, a.Free[ref])
	if own > 0 {
		a.Free[ref] -= own
		n -= own
	}
	if n > 0 && ref.EnvironmentID != "" {
		ref.EnvironmentID = ""
		a.Free[ref] = max(a.Free[ref]-n, 0)
	}
}

// IsValid returns true if the execution mode is a known value.
func (m ExecutionMode) IsValid() bool {
	switch m {
	case ExecutionModeHTTP, ExecutionModeWorker:
		return true
	default:
		return false
	}
}

// CronOverlapPolicy controls behavior when a cron tick fires while
// previous runs for the same job are still active.
type CronOverlapPolicy string

const (
	OverlapPolicyAllow         CronOverlapPolicy = "allow"
	OverlapPolicySkip          CronOverlapPolicy = "skip"
	OverlapPolicyCancelRunning CronOverlapPolicy = "cancel_running"
)

// IsValid returns true if the overlap policy is a known value.
func (p CronOverlapPolicy) IsValid() bool {
	switch p {
	case OverlapPolicyAllow, OverlapPolicySkip, OverlapPolicyCancelRunning:
		return true
	default:
		return false
	}
}

type RetryBackoffPolicy string

const (
	RetryBackoffExponential RetryBackoffPolicy = "exponential"
	RetryBackoffFixed       RetryBackoffPolicy = "fixed"
)

// StepOverride allows selectively enabling or disabling steps at trigger time.
type StepOverride struct {
	StepRef string `json:"step_ref"`
	Enabled bool   `json:"enabled"`
}

// Pipeline represents a pipeline DAG definition.
type Pipeline struct {
	ID        string `json:"id"`
	ProjectID string `json:"project_id"`
	// EnvironmentID pins the pipeline to one environment; "" is the whole project.
	EnvironmentID     string            `json:"environment_id,omitempty"`
	Name              string            `json:"name"`
	Slug              string            `json:"slug"`
	Description       string            `json:"description,omitempty"`
	Tags              map[string]string `json:"tags,omitempty"`
	Enabled           bool              `json:"enabled"`
	Version           int               `json:"version"`
	TimeoutSecs       int               `json:"timeout_secs,omitempty"`
	MaxConcurrentRuns int               `json:"max_concurrent_runs,omitempty"`
	MaxParallelSteps  int               `json:"max_parallel_steps,omitempty"`
	Cron              string            `json:"cron,omitempty"`
	CronTimezone      string            `json:"cron_timezone,omitempty"`
	CronOverlapPolicy CronOverlapPolicy `json:"cron_overlap_policy"`
	// UndoOnFailure undoes the steps of a run that fails or times out without a request. A canceled
	// run is always undone.
	UndoOnFailure       bool          `json:"undo_on_failure,omitempty"`
	VersionID           string        `json:"version_id,omitempty"`
	VersionPolicy       VersionPolicy `json:"version_policy,omitempty" enum:"pin,latest,minor"`
	BackwardsCompatible bool          `json:"backwards_compatible,omitempty"`
	CreatedBy           string        `json:"created_by,omitempty"`
	UpdatedBy           string        `json:"updated_by,omitempty"`
	CreatedAt           time.Time     `json:"created_at"`
	UpdatedAt           time.Time     `json:"updated_at"`
	// NoCanary is set by the read of a pipeline that found no canary of it, so a trigger need not look for one.
	// The zero value means the read did not look, and the trigger does.
	NoCanary bool `json:"-"`
}

// PipelineStep represents a step (node) within a pipeline DAG.
type PipelineStep struct {
	ID                        string             `json:"id"`
	PipelineID                string             `json:"pipeline_id"`
	JobID                     string             `json:"job_id,omitempty"`
	StepRef                   string             `json:"step_ref"`
	DependsOn                 []string           `json:"depends_on"`
	Condition                 json.RawMessage    `json:"condition,omitempty"`
	OnFailure                 FailurePolicy      `json:"on_failure"`
	Payload                   json.RawMessage    `json:"payload,omitempty"`
	StepType                  PipelineStepType   `json:"step_type,omitempty" enum:"job,approval,sub_pipeline,wait_for_event,sleep"`
	ApprovalTimeoutSecs       int                `json:"approval_timeout_secs,omitempty"`
	ApprovalApprovers         []string           `json:"approval_approvers,omitempty"`
	RetryMaxAttempts          int                `json:"retry_max_attempts,omitempty"`
	RetryBackoff              RetryBackoffPolicy `json:"retry_backoff,omitempty"`
	RetryInitialDelaySecs     int                `json:"retry_initial_delay_secs,omitempty"`
	RetryMaxDelaySecs         int                `json:"retry_max_delay_secs,omitempty"`
	TimeoutSecsOverride       int                `json:"timeout_secs_override,omitempty"`
	OutputTransform           string             `json:"output_transform,omitempty"`
	SubPipelineID             string             `json:"sub_pipeline_id,omitempty"`
	MaxNestingDepth           int                `json:"max_nesting_depth,omitempty"`
	EventKey                  string             `json:"event_key,omitempty"`
	EventTimeoutSecs          int                `json:"event_timeout_secs,omitempty"`
	EventNotifyURL            string             `json:"event_notify_url,omitempty"`
	EventFilterExpr           json.RawMessage    `json:"event_filter_expr,omitempty"`
	SleepDurationSecs         int                `json:"sleep_duration_secs,omitempty"`
	EventEmitKey              string             `json:"event_emit_key,omitempty"` // auto-send event on step completion
	ConcurrencyKey            string             `json:"concurrency_key,omitempty"`
	ResourceClass             string             `json:"resource_class,omitempty"`
	CostGateThresholdMicrousd int64              `json:"cost_gate_threshold_microusd,omitempty"`
	CostGateTimeoutSecs       int                `json:"cost_gate_timeout_secs,omitempty"`
	CostGateDefaultAction     string             `json:"cost_gate_default_action,omitempty"`
	ExpectedDurationSecs      int                `json:"expected_duration_secs,omitempty"`
	StageNotifications        json.RawMessage    `json:"stage_notifications,omitempty"`
	CompensationJobID         string             `json:"compensation_job_id,omitempty"`
	CompensationTimeoutSecs   int                `json:"compensation_timeout_secs,omitempty"`
	CreatedAt                 time.Time          `json:"created_at"`
}

// CompensationRun tracks a single compensation execution for a pipeline step.
type CompensationRun struct {
	ID                string          `json:"id"`
	PipelineRunID     string          `json:"pipeline_run_id"`
	StepRunID         string          `json:"step_run_id"`
	StepRef           string          `json:"step_ref"`
	CompensationJobID string          `json:"compensation_job_id"`
	JobRunID          string          `json:"job_run_id,omitempty"`
	Status            string          `json:"status"` // pending, running, completed, failed
	Input             json.RawMessage `json:"input,omitempty"`
	// OriginalOutputRef is the output of the step to undo when it is kept in object storage. Input then
	// leaves it out.
	OriginalOutputRef *ValueRef       `json:"original_output_ref,omitempty"`
	Output            json.RawMessage `json:"output,omitempty"`
	// OutputRef is set in place of Output when the result of the undo job is kept in object storage.
	OutputRef  *ValueRef  `json:"output_ref,omitempty"`
	Error      string     `json:"error,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

// CompensationRunStatus constants.
const (
	CompensationPending   = "pending"
	CompensationRunning   = "running"
	CompensationCompleted = "completed"
	CompensationFailed    = "failed"
)

// StageNotificationConfig defines notifications to send on step transitions.
type StageNotificationConfig struct {
	OnComplete bool `json:"on_complete,omitempty"`
	OnFailure  bool `json:"on_failure,omitempty"`
	OnSkipped  bool `json:"on_skipped,omitempty"`
}

// CanaryDeployment splits new runs between two versions of one job or one
// pipeline.
type CanaryDeployment struct {
	ID            string          `json:"id"`
	PipelineID    string          `json:"pipeline_id,omitempty"`
	JobID         string          `json:"job_id,omitempty"`
	ProjectID     string          `json:"project_id"`
	SourceVersion int             `json:"source_version"`
	TargetVersion int             `json:"target_version"`
	TrafficPct    int             `json:"traffic_pct"`
	Status        string          `json:"status"` // active, promoting, rolling_back, completed, rolled_back
	AutoPromote   json.RawMessage `json:"auto_promote_config,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
	CompletedAt   *time.Time      `json:"completed_at,omitempty"`
}

// Routes reports whether the canary still decides which version a new run gets
// when the definition is at version current: while it is active, and after a
// rollback until the definition is edited again.
func (c *CanaryDeployment) Routes(current int) bool {
	return c.Status == "active" || (c.Status == "rolled_back" && c.TargetVersion == current)
}

// CanaryTargetHealth is how the target version of a canary has been doing.
type CanaryTargetHealth struct {
	Runs           int
	FailureRatePct float64
	LatencyP99     time.Duration
}

// JobCostEstimate holds the cached average cost for a job based on recent runs.
type JobCostEstimate struct {
	JobID           string    `json:"job_id"`
	AvgCostMicrousd int64     `json:"avg_cost_microusd"`
	SampleCount     int       `json:"sample_count"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// PipelineDefinition is the document a pipeline version stores: the whole pipeline as a run executes it.
// A stored one never changes.
type PipelineDefinition struct {
	Name              string            `json:"name"`
	Slug              string            `json:"slug"`
	Description       string            `json:"description"`
	Enabled           bool              `json:"enabled"`
	TimeoutSecs       int               `json:"timeout_secs"`
	MaxConcurrentRuns int               `json:"max_concurrent_runs"`
	MaxParallelSteps  int               `json:"max_parallel_steps"`
	Cron              string            `json:"cron"`
	CronTimezone      string            `json:"cron_timezone"`
	CronOverlapPolicy CronOverlapPolicy `json:"cron_overlap_policy"`
	UndoOnFailure     bool              `json:"undo_on_failure"`
	Steps             []PipelineStep    `json:"steps"`
}

// PipelineDraft is an edit of a pipeline that is not yet a version. Runs never read it.
type PipelineDraft struct {
	PipelineID string `json:"pipeline_id"`
	// BaseVersion is the version the edit started from. A draft is published only over that version.
	BaseVersion int             `json:"base_version"`
	Definition  json.RawMessage `json:"definition"`
	UpdatedBy   string          `json:"updated_by,omitempty"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// Definition is the settings of the pipeline as a version stores them, with no steps.
func (w *Pipeline) Definition() PipelineDefinition {
	return PipelineDefinition{
		Name:              w.Name,
		Slug:              w.Slug,
		Description:       w.Description,
		Enabled:           w.Enabled,
		TimeoutSecs:       w.TimeoutSecs,
		MaxConcurrentRuns: w.MaxConcurrentRuns,
		MaxParallelSteps:  w.MaxParallelSteps,
		Cron:              w.Cron,
		CronTimezone:      w.CronTimezone,
		CronOverlapPolicy: w.CronOverlapPolicy,
		UndoOnFailure:     w.UndoOnFailure,
	}
}

// PipelineRun represents an execution instance of a pipeline.
type PipelineRun struct {
	// Asked is who asked for the run (events.Asked), or nothing for a run nobody asked for. Its created event carries
	// it, the relay writes the trigger's entry in the Record from it, and no read returns it.
	Asked      json.RawMessage `json:"-"`
	ID         string          `json:"id"`
	PipelineID string          `json:"pipeline_id"`
	ProjectID  string          `json:"project_id"`
	// EnvironmentID pins the run to one environment; "" is the whole project.
	EnvironmentID string            `json:"environment_id,omitempty"`
	Tags          map[string]string `json:"tags,omitempty"`
	Status        PipelineRunStatus `json:"status" enum:"running,paused,completed,failed,timed_out,canceled"`
	// FailureReason says why a failed run failed: job_error for a step, system_error for a run Strait
	// ended. It is empty in every other status.
	FailureReason FailureReason `json:"failure_reason,omitempty" enum:"job_error,system_error"`
	// UndoState is empty for a run that has no undo.
	UndoState        UndoState       `json:"undo_status,omitempty" enum:"running,done,failed"`
	TriggeredBy      string          `json:"triggered_by"`
	PipelineVersion  int             `json:"pipeline_version"`
	MaxParallelSteps int             `json:"max_parallel_steps,omitempty"`
	Payload          json.RawMessage `json:"payload,omitempty"`
	Error            string          `json:"error,omitempty"`
	StartedAt        *time.Time      `json:"started_at,omitempty"`
	FinishedAt       *time.Time      `json:"finished_at,omitempty"`
	ExpiresAt        *time.Time      `json:"expires_at,omitempty"`
	RetryOfRunID     string          `json:"retry_of_run_id,omitempty"`
	// WaitsForUndoOf is the run whose undo has to end before this retry starts. The run is held while
	// it has no StartedAt.
	WaitsForUndoOf      string `json:"waits_for_undo_of,omitempty"`
	ParentPipelineRunID string `json:"parent_pipeline_run_id,omitempty"`
	ParentStepRunID     string `json:"parent_step_run_id,omitempty"`
	PipelineVersionID   string `json:"pipeline_version_id,omitempty"`
	// StepOverrides are the steps the trigger turned on or off. The run executes its version with them
	// applied.
	StepOverrides        []StepOverride    `json:"step_overrides,omitempty"`
	CreatedBy            string            `json:"created_by,omitempty"`
	ExpectedCompletionAt *time.Time        `json:"expected_completion_at,omitempty"`
	TraceContext         map[string]string `json:"trace_context,omitempty"`
	// TraceID is read from TraceContext; the API returns it and nothing stores it.
	TraceID   string    `json:"trace_id,omitempty" doc:"W3C trace id of the run, the same for every job run of its steps. Absent when the run started with no trace."`
	CreatedAt time.Time `json:"created_at"`
	// ScheduleID and ScheduleName are the schedule that started the run. They stay when it is deleted.
	ScheduleID   string `json:"-"`
	ScheduleName string `json:"-"`
	CacheVersion int64  `json:"-"`
}

// Held reports whether the run is a retry that has not started because it waits for the undo of an older
// run.
func (r *PipelineRun) Held() bool { return r.WaitsForUndoOf != "" && r.StartedAt == nil }

// PipelineStepRun represents execution of a single step within a pipeline run.
type PipelineStepRun struct {
	ID             string          `json:"id"`
	PipelineRunID  string          `json:"pipeline_run_id"`
	PipelineStepID string          `json:"pipeline_step_id"`
	StepRef        string          `json:"step_ref"`
	JobRunID       string          `json:"job_run_id,omitempty"`
	Attempt        int             `json:"attempt"`
	Status         StepRunStatus   `json:"status"`
	DepsCompleted  int             `json:"deps_completed"`
	DepsRequired   int             `json:"deps_required"`
	Output         json.RawMessage `json:"output,omitempty"`
	// OutputRef is set in place of Output when the output is kept in object storage.
	OutputRef  *ValueRef  `json:"output_ref,omitempty"`
	Error      string     `json:"error,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	// OutputFrom is the step run a new step run takes OutputRef from, as in a retried run.
	OutputFrom string `json:"-"`
	// Counted is set when a step is created already final and its dependents'
	// counts already include it, as in a retried run.
	Counted bool `json:"-"`
}

// PipelineDeadLetter is a pipeline event that failed on every allowed attempt
// and waits to be replayed.
type PipelineDeadLetter struct {
	ID        string `json:"id"`
	ProjectID string `json:"project_id"`
	// Kind says what the event is, as the kinds of timers do.
	Kind      string `json:"kind"`
	SubjectID string `json:"subject_id"`
	// PipelineRunID is empty for a run timeout of a run outside a pipeline.
	PipelineRunID string    `json:"pipeline_run_id,omitempty"`
	Attempts      int       `json:"attempts"`
	LastError     string    `json:"last_error"`
	DeadAt        time.Time `json:"dead_at"`
}

type PipelineStepDecision struct {
	ID            string          `json:"id"`
	PipelineRunID string          `json:"pipeline_run_id"`
	StepRunID     string          `json:"step_run_id"`
	StepRef       string          `json:"step_ref"`
	DecisionType  string          `json:"decision_type"`
	Decision      string          `json:"decision"`
	Explanation   string          `json:"explanation"`
	Details       json.RawMessage `json:"details,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
}

// TimelineStep represents a single step in a Gantt-chart-friendly timeline view.
type TimelineStep struct {
	StepRunID      string     `json:"step_run_id"`
	StepRef        string     `json:"step_ref"`
	Status         string     `json:"status"`
	StartedAt      *time.Time `json:"started_at,omitempty"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
	DurationMs     int64      `json:"duration_ms"`
	ParallelWith   []string   `json:"parallel_with,omitempty"`
	OnCriticalPath bool       `json:"on_critical_path"`
	WaitMs         int64      `json:"wait_ms"`
}

// TimelineResponse is the response for the pipeline run timeline endpoint.
type TimelineResponse struct {
	PipelineRunID string     `json:"pipeline_run_id"`
	Status        string     `json:"status"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	FinishedAt    *time.Time `json:"finished_at,omitempty"`
	TotalMs       int64      `json:"total_ms"`
	// ExpectedCompletionAt is when a running run should end, when that is known.
	ExpectedCompletionAt *time.Time     `json:"expected_completion_at,omitempty"`
	Steps                []TimelineStep `json:"steps"`
}

// EventTrigger represents a durable wait for an external event signal.
type EventTrigger struct {
	ID                string          `json:"id"`
	EventKey          string          `json:"event_key"`
	ProjectID         string          `json:"project_id"`
	EnvironmentID     string          `json:"environment_id,omitempty"`       // optional env binding; empty means project-wide / legacy
	SourceType        string          `json:"source_type"`                    // "pipeline_step", "job_run" or "workflow_run"
	PipelineRunID     string          `json:"pipeline_run_id,omitempty"`      // set if source_type = pipeline_step
	PipelineStepRunID string          `json:"pipeline_step_run_id,omitempty"` // set if source_type = pipeline_step
	JobRunID          string          `json:"job_run_id,omitempty"`           // set if source_type = job_run
	WorkflowRunID     string          `json:"workflow_run_id,omitempty"`      // set if source_type = workflow_run
	Status            string          `json:"status"`                         // waiting, received, timed_out, canceled
	RequestPayload    json.RawMessage `json:"request_payload,omitempty"`
	ResponsePayload   json.RawMessage `json:"response_payload,omitempty"`
	TimeoutSecs       int             `json:"timeout_secs"`
	RequestedAt       time.Time       `json:"requested_at"`
	ReceivedAt        *time.Time      `json:"received_at,omitempty"`
	ExpiresAt         time.Time       `json:"expires_at,omitzero"` // only the wait of a workflow run may have none
	Error             string          `json:"error,omitempty"`
	NotifyURL         string          `json:"notify_url,omitempty"`    // optional webhook URL to call on creation
	NotifyStatus      string          `json:"notify_status,omitempty"` // pending, sent, failed
	TriggerType       string          `json:"trigger_type,omitempty"`  // "event" (default) or "sleep"
	SentBy            string          `json:"sent_by,omitempty"`       // who resolved the trigger (API key ID, "internal", or "auto-emit")
	FilterExpr        json.RawMessage `json:"filter_expr,omitempty"`   // an event resolves the wait only when its payload matches
}

// DeploymentStrategy defines the rollout strategy for a deployment version.
type DeploymentStrategy string

const (
	DeploymentStrategyDirect DeploymentStrategy = "direct"
	DeploymentStrategyCanary DeploymentStrategy = "canary"
)

// IsValid returns true if the deployment strategy is a known value.
func (s DeploymentStrategy) IsValid() bool {
	switch s {
	case DeploymentStrategyDirect, DeploymentStrategyCanary:
		return true
	default:
		return false
	}
}

// WorkerStatus is the lifecycle state of a registered worker.
type WorkerStatus string

const (
	WorkerStatusActive   WorkerStatus = "active"
	WorkerStatusDraining WorkerStatus = "draining"
	WorkerStatusOffline  WorkerStatus = "offline"
)

// Worker represents a registered worker process that polls for and executes job runs.
type Worker struct {
	ID        string `json:"id"`
	ProjectID string `json:"project_id"`
	// EnvironmentID is the environment the worker's API key is bound to, "" for a
	// key of the whole project.
	EnvironmentID string `json:"-"`
	QueueName     string `json:"queue_name"`
	Hostname      string `json:"hostname"`
	Version       string `json:"version"`
	// ProtocolVersion is the worker protocol version of its newest stream, "" for a
	// worker that last connected before versions were stored.
	ProtocolVersion string `json:"protocol_version"`
	// Queues, JobSlugs and SlotsTotal are what the worker said when it connected, for an
	// engine in another process. Its credits change SlotsTotal later. No JobSlugs means every job, and
	// one empty slug alone means none.
	Queues     []string `json:"-"`
	JobSlugs   []string `json:"-"`
	SlotsTotal int      `json:"-"`
	// SlotsCarried is how many of the slots calls of earlier streams hold that no open task accounts for.
	SlotsCarried int `json:"-"`
	// GatewayID is the gateway that delivers the tasks of other processes to the worker, "" for none.
	GatewayID string `json:"-"`
	// CodeVersion is the build the worker runs, and WorkflowSlugs the workflows of it that it may be
	// called for. A worker gets the call of a workflow run only when both match the run.
	CodeVersion   string   `json:"-"`
	WorkflowSlugs []string `json:"-"`
	// RegistrationID names the registration that writes the row, a UUID, "" for none.
	RegistrationID string `json:"-"`
	// APIKeyID is the API key that owns the live stream of the worker, a UUID, "" for unknown.
	APIKeyID string `json:"-"`
	// StreamLease is how long the lease of the worker's stream runs from its registration.
	// RegisterWorker keeps the stored lease when it is zero.
	StreamLease  time.Duration `json:"-"`
	Status       WorkerStatus  `json:"status"`
	LastSeenAt   time.Time     `json:"last_seen_at"`
	RegisteredAt time.Time     `json:"registered_at"`
}

// WorkerTaskStatus is the lifecycle state of a task assigned to a worker.
type WorkerTaskStatus string

const (
	WorkerTaskStatusAssigned       WorkerTaskStatus = "assigned"
	WorkerTaskStatusAccepted       WorkerTaskStatus = "accepted"
	WorkerTaskStatusResultReceived WorkerTaskStatus = "result_received"
	WorkerTaskStatusFinalizing     WorkerTaskStatus = "finalizing"
	WorkerTaskStatusCompleted      WorkerTaskStatus = "completed"
	WorkerTaskStatusFailed         WorkerTaskStatus = "failed"
)

// WorkerTask represents a job run assigned to a specific worker.
type WorkerTask struct {
	ID         string            `json:"id"`
	WorkerID   string            `json:"worker_id"`
	RunID      string            `json:"run_id"`
	ProjectID  string            `json:"project_id"`
	Attempt    int               `json:"attempt"`
	Status     WorkerTaskStatus  `json:"status"`
	AssignedAt time.Time         `json:"assigned_at"`
	AcceptedAt *time.Time        `json:"accepted_at,omitempty"`
	FinishedAt *time.Time        `json:"finished_at,omitempty"`
	Result     *WorkerTaskResult `json:"result,omitempty"`

	// GatewayID is the process that delivers the task, EngineID the one that waits for its
	// answer when that is another process, and Call what the first needs from the second.
	GatewayID string      `json:"-"`
	EngineID  string      `json:"-"`
	Call      *WorkerCall `json:"-"`
	// Delivered marks a task written by the process that also sends it, which needs no claim.
	Delivered bool `json:"-"`
}

// Claim is the claim generation of the run the task was given for, 0 for a task that does not say.
func (t *WorkerTask) Claim() int64 {
	if t.Call == nil {
		return 0
	}
	return t.Call.Claim
}

// WorkerCall is what an engine knows of a call and a gateway cannot read from the run or its job.
// It is stored with the task, so it holds no secret and no token: the gateway signs both itself.
type WorkerCall struct {
	JobSlug string `json:"job_slug"`
	Queue   string `json:"queue"`
	// JobVersion is the version of the job the run is pinned to, whose signing secret applies.
	JobVersion int `json:"job_version"`
	// Signed is true when the job has a signing secret, so a gateway that finds none refuses the
	// task instead of sending it unsigned.
	Signed bool `json:"signed,omitempty"`
	// Claim is the claim generation the run token is bound to.
	Claim int64 `json:"claim"`
	// Deadline is when the engine stops waiting for the attempt.
	Deadline time.Time `json:"deadline"`
	// TokenExpiresAt is when the run token ends.
	TokenExpiresAt time.Time `json:"token_expires_at"`
	IdempotencyKey string    `json:"idempotency_key"`
	// EndsAt is the deadline the worker is told, on the clock of the database that also holds the
	// run timeout. Deadline is the same moment on the clock of the engine.
	EndsAt time.Time `json:"ends_at,omitzero"`
	// Trace is the trace context of the run, by header name.
	Trace map[string]string `json:"trace,omitempty"`
	// PayloadRef is the payload of the run when it is kept in object storage.
	PayloadRef *ValueRef `json:"payload_ref,omitempty"`
	// Workflow is set for the call of a workflow run, and JobSlug is then empty.
	Workflow *WorkerWorkflowCall `json:"workflow,omitempty"`
	// Resume is set on a retry of a job that left something behind.
	Resume *CallResume `json:"resume,omitempty"`
}

// CallResume is what the attempts before a call left for it.
type CallResume struct {
	// Checkpoint is the state of the last checkpoint as JSON, and CheckpointAt when it was saved.
	Checkpoint    json.RawMessage `json:"checkpoint,omitempty"`
	CheckpointAt  time.Time       `json:"checkpoint_at,omitzero"`
	PreviousError string          `json:"previous_error,omitempty"`
}

// WorkerWorkflowCall is what a task for a workflow run carries besides the fields of every task. It holds no
// secret and no token: the process that holds the worker's stream signs the call token.
type WorkerWorkflowCall struct {
	// Slug and CodeVersion name what the worker must serve to take the call.
	Slug        string `json:"slug"`
	CodeVersion string `json:"code_version"`
	// EnvironmentID is the environment of the run, which the call token names.
	EnvironmentID string `json:"environment_id,omitempty"`
	// MaxSteps is the most rows the journal of the run may hold, which the call token carries.
	MaxSteps int `json:"max_steps"`
	// Cleanup marks the call of a cleanup run, which the call token carries.
	Cleanup bool `json:"cleanup,omitempty"`
	// Call is the encoded TaskAssignment.workflow_call: the first page of the journal and the limits.
	Call []byte `json:"call"`
}

// WorkerTaskResult is the durable TaskResult payload accepted from the worker
// stream before executor finalization commits terminal run state.
type WorkerTaskResult struct {
	Status     string          `json:"status"`
	Output     json.RawMessage `json:"output,omitempty"`
	Error      string          `json:"error,omitempty"`
	DurationMS int64           `json:"duration_ms,omitempty"`
	ReceivedAt *time.Time      `json:"received_at,omitempty"`
}
