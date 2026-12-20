package rest

import (
	"encoding/json"
	"time"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// Pipeline is a pipeline as the API sends it.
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
	// UndoOnFailure undoes the steps of a run that fails or times out without a request. A canceled
	// run is always undone.
	UndoOnFailure       bool                 `json:"undo_on_failure,omitempty"`
	VersionID           string               `json:"version_id,omitempty"`
	VersionPolicy       domain.VersionPolicy `json:"version_policy,omitempty" enum:"pin,latest,minor"`
	BackwardsCompatible bool                 `json:"backwards_compatible,omitempty"`
	CreatedBy           string               `json:"created_by,omitempty"`
	UpdatedBy           string               `json:"updated_by,omitempty"`
	CreatedAt           time.Time            `json:"created_at"`
	UpdatedAt           time.Time            `json:"updated_at"`
}

func newPipeline(v *domain.Pipeline) *Pipeline {
	if v == nil {
		return nil
	}
	return &Pipeline{
		ID:                  v.ID,
		ProjectID:           v.ProjectID,
		EnvironmentID:       v.EnvironmentID,
		Name:                v.Name,
		Slug:                v.Slug,
		Description:         v.Description,
		Tags:                v.Tags,
		Enabled:             v.Enabled,
		Version:             v.Version,
		TimeoutSecs:         v.TimeoutSecs,
		MaxConcurrentRuns:   v.MaxConcurrentRuns,
		MaxParallelSteps:    v.MaxParallelSteps,
		UndoOnFailure:       v.UndoOnFailure,
		VersionID:           v.VersionID,
		VersionPolicy:       v.VersionPolicy,
		BackwardsCompatible: v.BackwardsCompatible,
		CreatedBy:           v.CreatedBy,
		UpdatedBy:           v.UpdatedBy,
		CreatedAt:           v.CreatedAt,
		UpdatedAt:           v.UpdatedAt,
	}
}

// PipelineVersion is one published definition of a pipeline as the API sends it.
type PipelineVersion struct {
	ID                string    `json:"id"`
	PipelineID        string    `json:"pipeline_id"`
	Version           int       `json:"version"`
	ProjectID         string    `json:"project_id"`
	Name              string    `json:"name"`
	Slug              string    `json:"slug"`
	Description       string    `json:"description,omitempty"`
	Enabled           bool      `json:"enabled"`
	TimeoutSecs       int       `json:"timeout_secs"`
	MaxConcurrentRuns int       `json:"max_concurrent_runs"`
	MaxParallelSteps  int       `json:"max_parallel_steps"`
	UndoOnFailure     bool      `json:"undo_on_failure,omitempty"`
	VersionID         string    `json:"version_id,omitempty"`
	CreatedBy         string    `json:"created_by,omitempty"`
	UpdatedBy         string    `json:"updated_by,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
}

func newPipelineVersion(v *domain.PipelineVersion) *PipelineVersion {
	if v == nil {
		return nil
	}
	return &PipelineVersion{
		ID:                v.ID,
		PipelineID:        v.PipelineID,
		Version:           v.Version,
		ProjectID:         v.ProjectID,
		Name:              v.Name,
		Slug:              v.Slug,
		Description:       v.Description,
		Enabled:           v.Enabled,
		TimeoutSecs:       v.TimeoutSecs,
		MaxConcurrentRuns: v.MaxConcurrentRuns,
		MaxParallelSteps:  v.MaxParallelSteps,
		UndoOnFailure:     v.UndoOnFailure,
		VersionID:         v.VersionID,
		CreatedBy:         v.CreatedBy,
		UpdatedBy:         v.UpdatedBy,
		CreatedAt:         v.CreatedAt,
	}
}

// PipelineStep is a step of a pipeline as the API sends it. The address it calls has only its scheme and host.
type PipelineStep struct {
	ID                        string                    `json:"id"`
	PipelineID                string                    `json:"pipeline_id"`
	JobID                     string                    `json:"job_id,omitempty"`
	StepRef                   string                    `json:"step_ref"`
	DependsOn                 []string                  `json:"depends_on"`
	Condition                 json.RawMessage           `json:"condition,omitempty"`
	OnFailure                 domain.FailurePolicy      `json:"on_failure"`
	Payload                   json.RawMessage           `json:"payload,omitempty"`
	StepType                  domain.PipelineStepType   `json:"step_type,omitempty" enum:"job,approval,sub_pipeline,wait_for_event,sleep"`
	ApprovalTimeoutSecs       int                       `json:"approval_timeout_secs,omitempty"`
	ApprovalApprovers         []string                  `json:"approval_approvers,omitempty"`
	RetryMaxAttempts          int                       `json:"retry_max_attempts,omitempty"`
	RetryBackoff              domain.RetryBackoffPolicy `json:"retry_backoff,omitempty"`
	RetryInitialDelaySecs     int                       `json:"retry_initial_delay_secs,omitempty"`
	RetryMaxDelaySecs         int                       `json:"retry_max_delay_secs,omitempty"`
	TimeoutSecsOverride       int                       `json:"timeout_secs_override,omitempty"`
	OutputTransform           string                    `json:"output_transform,omitempty"`
	SubPipelineID             string                    `json:"sub_pipeline_id,omitempty"`
	MaxNestingDepth           int                       `json:"max_nesting_depth,omitempty"`
	EventKey                  string                    `json:"event_key,omitempty"`
	EventTimeoutSecs          int                       `json:"event_timeout_secs,omitempty"`
	EventNotifyURL            string                    `json:"event_notify_url,omitempty"`
	EventFilterExpr           json.RawMessage           `json:"event_filter_expr,omitempty"`
	SleepDurationSecs         int                       `json:"sleep_duration_secs,omitempty"`
	EventEmitKey              string                    `json:"event_emit_key,omitempty"`
	ConcurrencyKey            string                    `json:"concurrency_key,omitempty"`
	ResourceClass             string                    `json:"resource_class,omitempty"`
	CostGateThresholdMicrousd int64                     `json:"cost_gate_threshold_microusd,omitempty"`
	CostGateTimeoutSecs       int                       `json:"cost_gate_timeout_secs,omitempty"`
	CostGateDefaultAction     string                    `json:"cost_gate_default_action,omitempty"`
	ExpectedDurationSecs      int                       `json:"expected_duration_secs,omitempty"`
	StageNotifications        json.RawMessage           `json:"stage_notifications,omitempty"`
	CompensationJobID         string                    `json:"undo_job_id,omitempty"`
	CompensationTimeoutSecs   int                       `json:"undo_timeout_secs,omitempty"`
	CreatedAt                 time.Time                 `json:"created_at"`
}

func newPipelineStep(v *domain.PipelineStep) *PipelineStep {
	if v == nil {
		return nil
	}
	return &PipelineStep{
		ID:                        v.ID,
		PipelineID:                v.PipelineID,
		JobID:                     v.JobID,
		StepRef:                   v.StepRef,
		DependsOn:                 v.DependsOn,
		Condition:                 v.Condition,
		OnFailure:                 v.OnFailure,
		Payload:                   v.Payload,
		StepType:                  v.StepType,
		ApprovalTimeoutSecs:       v.ApprovalTimeoutSecs,
		ApprovalApprovers:         v.ApprovalApprovers,
		RetryMaxAttempts:          v.RetryMaxAttempts,
		RetryBackoff:              v.RetryBackoff,
		RetryInitialDelaySecs:     v.RetryInitialDelaySecs,
		RetryMaxDelaySecs:         v.RetryMaxDelaySecs,
		TimeoutSecsOverride:       v.TimeoutSecsOverride,
		OutputTransform:           v.OutputTransform,
		SubPipelineID:             v.SubPipelineID,
		MaxNestingDepth:           v.MaxNestingDepth,
		EventKey:                  v.EventKey,
		EventTimeoutSecs:          v.EventTimeoutSecs,
		EventNotifyURL:            httputil.RedactURLForLog(v.EventNotifyURL),
		EventFilterExpr:           v.EventFilterExpr,
		SleepDurationSecs:         v.SleepDurationSecs,
		EventEmitKey:              v.EventEmitKey,
		ConcurrencyKey:            v.ConcurrencyKey,
		ResourceClass:             v.ResourceClass,
		CostGateThresholdMicrousd: v.CostGateThresholdMicrousd,
		CostGateTimeoutSecs:       v.CostGateTimeoutSecs,
		CostGateDefaultAction:     v.CostGateDefaultAction,
		ExpectedDurationSecs:      v.ExpectedDurationSecs,
		StageNotifications:        v.StageNotifications,
		CompensationJobID:         v.CompensationJobID,
		CompensationTimeoutSecs:   v.CompensationTimeoutSecs,
		CreatedAt:                 v.CreatedAt,
	}
}

// newPipelineSteps is never nil, so the list of a pipeline without steps is empty, not null.
func newPipelineSteps(steps []domain.PipelineStep) []PipelineStep {
	return append([]PipelineStep{}, answersOf(steps, newPipelineStep)...)
}
