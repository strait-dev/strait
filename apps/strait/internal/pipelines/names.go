package pipelines

// Field names of the writes that move a step or pipeline run.
const (
	fieldError         = "error"
	fieldFailureReason = "failure_reason"
	fieldFinishedAt    = "finished_at"
	fieldStartedAt     = "started_at"
)

// Keys of the event, audit and notification payloads.
const (
	keyApprovalID    = "approval_id"
	keyDecision      = "decision"
	keyExpiresAt     = "expires_at"
	keyProjectID     = "project_id"
	keyStepRef       = "step_ref"
	keyStepRunID     = "step_run_id"
	keyPipelineID    = "pipeline_id"
	keyPipelineRunID = "pipeline_run_id"
)

const (
	// actorSystem is the audit actor and actor type of what Strait does itself.
	actorSystem = "system"
	// outcomeError labels a metric of an operation that failed.
	outcomeError = "error"
	// labelUnknown stands for a metric label value outside the known set.
	labelUnknown = "unknown"
	// defaultResourceClass is the class of a step that names none.
	defaultResourceClass = "small"
	// Operators of a step condition that more than one switch names.
	conditionContains     = "contains"
	conditionStepStatus   = "step_status"
	conditionStepStatusIn = "step_status_in"
	conditionNot          = "not"
	conditionAllOf        = "all_of"
	conditionAnyOf        = "any_of"
	conditionGTE          = "gte"
	conditionLTE          = "lte"
	conditionRegex        = "regex"
)
