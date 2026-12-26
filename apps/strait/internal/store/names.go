package store

// The column names that are also the patch keys of a run, a pipeline run or a
// step run. Callers pass them in a fields map.
const (
	fieldAttempt           = "attempt"
	fieldRetryingSince     = "retrying_since"
	fieldDeclaredError     = "declared_error"
	fieldDebugMode         = "debug_mode"
	fieldDispatchTrace     = "dispatch_trace"
	fieldError             = "error"
	fieldExpiresAt         = "expires_at"
	fieldFailureReason     = "failure_reason"
	fieldFinishedAt        = "finished_at"
	fieldJobRunID          = "job_run_id"
	fieldLineageDepth      = "lineage_depth"
	fieldMetadata          = "metadata"
	fieldTags              = "tags"
	fieldNextRetryAt       = "next_retry_at"
	fieldPayload           = "payload"
	fieldPriority          = "priority"
	fieldResult            = "result"
	fieldPayloadRef        = "payload_ref"
	fieldResultRef         = "result_ref"
	fieldScheduledAt       = "scheduled_at"
	fieldStartedAt         = "started_at"
	fieldTriggeredBy       = "triggered_by"
	fieldPipelineStepRunID = "pipeline_step_run_id"
)

// Names several statements and payloads share.
const (
	keyEnabled     = "enabled"
	keyName        = "name"
	keyPreferences = "preferences"
	keyProjectID   = "project_id"

	// auditSystemActor is the actor of a record the platform writes itself.
	auditSystemActor = "system"

	setStatusClause = "status = $1"

	pgDeadlockDetected = "40P01"
)
