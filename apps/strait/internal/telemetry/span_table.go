package telemetry

import (
	"strings"

	"strait/internal/domain"
)

// The names of the spans a run goes through. A database query is "store." and the name of the store method, the work
// of an API handler is "api." and the name of its operation, and a request to the API is named by its route.
const (
	// SpanExecutorExecute is one attempt of a job run.
	SpanExecutorExecute = "executor.Execute"
	// SpanDispatchHTTP is the call to the customer's endpoint for an attempt.
	SpanDispatchHTTP = "dispatch.http"
	// SpanWorkflowCall is one call of a workflow run, over HTTP or on a worker.
	SpanWorkflowCall = "workflow.call"
	// SpanWorkflowStep is one step of a workflow run: the work, when its result is saved, and with SpanKeyReplay a result
	// that a later call got back.
	SpanWorkflowStep = "workflow.step"
	// SpanNotificationSend is one delivery to a notification channel.
	SpanNotificationSend = "notification.Send"
	// The messages of a worker on its stream.
	SpanWorkerConnect      = "grpc.Connect"
	SpanWorkerTaskResult   = "grpc.TaskResult"
	SpanWorkerAck          = "grpc.Ack"
	SpanWorkerStepSave     = "grpc.StepSave"
	SpanWorkerTokenRefresh = "grpc.TokenRefresh" //nolint:gosec // The name of a span, not a credential.
	SpanWorkerDrain        = "grpc.Drain"
)

// spanFamilyPrefixes start the names that are made of a fixed word and the name of a Go method or an API operation.
var spanFamilyPrefixes = []string{"store.", "api."}

// spanNames holds every name that is no route and of no family.
var spanNames = spanSet(
	SpanExecutorExecute, SpanDispatchHTTP, SpanWorkflowCall, SpanWorkflowStep, SpanNotificationSend,
	SpanWorkerConnect, SpanWorkerTaskResult, SpanWorkerAck, SpanWorkerStepSave, SpanWorkerTokenRefresh, SpanWorkerDrain,

	"executor.HandleFailure", "executor.HandleRunTimeout", "executor.HandleSuccess",
	"executor.HandleSystemFailure", "executor.HandleTimeout",

	"queue.Backpressure.TryConsume", "queue.CreateRunsInTx", "queue.Enqueue", "queue.EnqueueAcceptedBatchInTx",
	"queue.EnqueueBatch", "queue.EnqueueInTx", "queue.ParkBehindGate", "queue.PgQueDequeue", "queue.ReleaseGatedRuns",

	"pipeline.EvaluateCanaries", "pipeline.FireDueTimers", "pipeline.OnEventReceived", "pipeline.OnJobRunTerminal",
	"pipeline.OnJobRunsTerminal", "pipeline.OnStepCompleted", "pipeline.OnStepFailed", "pipeline.ReconcilePipelineRun",
	"pipeline.ReplayPipelineRun", "pipeline.ReplayPipelineSteps", "pipeline.RetryPipelineRun",
	"pipeline.RetryPipelineStep", "pipeline.TriggerPipeline",
	"pipeline.UndoPipelineRun", "pipeline.advanceUndo", "pipeline.startStep",

	"cron.FireDue", "cron.FireJob", "cron.StartRun", "batch.FlushRun", "debounce.FireRun",
	"scheduler.DependencyRelease.RunOnce", "scheduler.Retention.TrimRecords",
	"reaper.PurgeDeadAPIKeys", "reaper.ReapExpired", "reaper.ReapInconsistentEventTriggers",
	"reaper.ReapOldEventTriggers", "reaper.ReapOutboxRetention", "reaper.ReapStale", "reaper.ReapStalledPipelines",
	"reaper.reapDeadletter", "reaper.reclaimAuditDeadletter",

	"bigvalue.Put", "bigvalue.Sweep", "events.Deliver", "grpc.audit_group.commit", "logdrain.Deliver",
	"projects.Open", "projects.OpenAll", "projects.Seal",
	"usage.Admit", "usage.Prepare", "usage.SweepOwedRunCosts",
	"webhook.AttemptBatchDelivery", "webhook.AttemptDelivery", "webhook.Claim",
)

// KnownSpanName reports whether a span may have the name. It does not know the routes of the API.
func KnownSpanName(name string) bool {
	for _, prefix := range spanFamilyPrefixes {
		if method, ok := strings.CutPrefix(name, prefix); ok {
			return method != "" && !strings.ContainsAny(method, " /")
		}
	}
	return spanNames[name]
}

// The attribute keys of the spans of a run. An id is exported with its public prefix (run_01jx...), so a caller
// passes the id as it has it.
const (
	SpanKeyProjectID              = "project_id"
	SpanKeyEnvironmentID          = "environment_id"
	SpanKeyRunID                  = "run_id"
	SpanKeyJobID                  = "job_id"
	SpanKeyWorkflowID             = "workflow_id"
	SpanKeyWorkerID               = "worker_id"
	SpanKeyNotificationDeliveryID = "notification_delivery_id"
	SpanKeyChannelID              = "channel_id"

	SpanKeyAttempt     = "attempt"
	SpanKeyMaxAttempts = "max_attempts"
	SpanKeyJobVersion  = "job_version"
	SpanKeyEndpoint    = "endpoint"
	SpanKeyMode        = "mode"
	SpanKeyOutcome     = "outcome"
	SpanKeyStatus      = "status"
	SpanKeyStatusCode  = "status_code"
	SpanKeyChannelType = "channel_type"
	SpanKeySteps       = "steps"
	// SpanKeyKind is what a schedule starts or a run is: job, pipeline or workflow.
	SpanKeyKind = "kind"

	// SpanKeyStep is the key of a step in the journal, a hash: the name of a step is the customer's text.
	SpanKeyStep        = "step_key"
	SpanKeyStepType    = "step_type"
	SpanKeyStepState   = "step_state"
	SpanKeyStepAttempt = "step_attempt"
	// SpanKeyResultSize is the size in bytes of a step result saved in the journal.
	SpanKeyResultSize = "result_size"
	// SpanKeyReplay is true on the span of a result that was saved by an earlier call and did no work now.
	SpanKeyReplay = "replay"

	// SpanKeyErrorCode names the error of a failed span, and SpanKeyErrorExpected tells a typed error from a defect.
	SpanKeyErrorCode     = "error.code"
	SpanKeyErrorExpected = "error.expected"

	// The keys OpenTelemetry gives to an exception.
	spanKeyExceptionType  = "exception.type"
	spanKeyExceptionStack = "exception.stacktrace"
)

// SpanAttribute is how a key leaves the process.
type SpanAttribute struct {
	// Name is the exported key.
	Name string
	// ID is the prefix of the public form of an id, or empty for a value that is no id.
	ID domain.IDPrefix
	// Text keeps a value as it is: a stack trace, which names code and no value.
	Text bool
}

// spanAttributes holds every key a span, a span event or a link may carry. A key that is not here is dropped at
// export.
var spanAttributes = spanAttributeTable()

func spanAttributeTable() map[string]SpanAttribute {
	table := map[string]SpanAttribute{
		SpanKeyProjectID:              {ID: domain.IDPrefixProject},
		SpanKeyEnvironmentID:          {ID: domain.IDPrefixEnvironment},
		SpanKeyRunID:                  {ID: domain.IDPrefixRun},
		SpanKeyJobID:                  {ID: domain.IDPrefixJob},
		SpanKeyWorkflowID:             {ID: domain.IDPrefixWorkflow},
		SpanKeyNotificationDeliveryID: {ID: domain.IDPrefixNotificationDelivery},
		SpanKeyChannelID:              {ID: domain.IDPrefixNotificationChannel},
		"webhook_delivery_id":         {ID: domain.IDPrefixWebhookDelivery},
		"pipeline_id":                 {ID: domain.IDPrefixPipeline},
		spanKeyExceptionStack:         {Text: true},
	}
	for _, key := range []string{
		SpanKeyWorkerID, SpanKeyAttempt, SpanKeyMaxAttempts, SpanKeyJobVersion, SpanKeyEndpoint, SpanKeyMode, SpanKeyOutcome, SpanKeyStatus,
		SpanKeyStatusCode, SpanKeyChannelType, SpanKeySteps, SpanKeyKind, SpanKeyStep, SpanKeyStepType, SpanKeyStepState, SpanKeyStepAttempt, SpanKeyResultSize,
		SpanKeyReplay, SpanKeyErrorCode, SpanKeyErrorExpected, spanKeyExceptionType,

		"actor_id", "audit.events", "audit.events_failed", "batch.size", "bucket", "claim.size", "claim.walked",
		"dead_letters_hidden", "from", "key_provider", "leader", "limit", "moves", "period_hours",
		"pipeline.handoff_group_size", "reclaim.abandoned", "reclaim.batch_size", "reclaim.failed",
		"reclaim.succeeded", "record.entries", "recorded", "released", "request_id", "routes", "schedules", "to",
		"usage.leased", "usage.meter", "value.size", "values.claimed", "values.deleted", "values.due", "webhook.host",
		"workers",

		// The keys of a request to the API. The address, the user name and the user agent of the caller are left
		// out: they say who called and may hold any text.
		"http.method", "http.route", "http.scheme", "http.status_code", "http.flavor", "net.host.name", "net.host.port",
		"net.protocol.name", "net.protocol.version",
	} {
		table[key] = SpanAttribute{}
	}
	for key, attr := range table {
		attr.Name = key
		table[key] = attr
	}
	// The other names a key has in the code.
	for key, name := range map[string]string{
		"run.id": SpanKeyRunID, "job.id": SpanKeyJobID, "project.id": SpanKeyProjectID, "actor.id": "actor_id",
		"delivery.id": "webhook_delivery_id", "strait.project_id": SpanKeyProjectID,
		"strait.environment_id": SpanKeyEnvironmentID, "strait.key_provider": "key_provider", "strait.request_id": "request_id",
		"job.endpoint": SpanKeyEndpoint, "job.version": SpanKeyJobVersion, "run.attempt": SpanKeyAttempt,
	} {
		table[key] = table[name]
	}
	return table
}

// LookupSpanKey returns how the key leaves the process, and false for a key that is in no table and is dropped.
func LookupSpanKey(key string) (SpanAttribute, bool) {
	attr, ok := spanAttributes[key]
	return attr, ok
}

func spanSet(values ...string) map[string]bool {
	set := make(map[string]bool, len(values))
	for _, value := range values {
		set[value] = true
	}
	return set
}
