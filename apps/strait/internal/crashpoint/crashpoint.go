// Package crashpoint marks named kill points on the run path for the crash
// harness in internal/crash.
//
// In a normal build Hit is an empty function that the compiler inlines away.
// Built with -tags crash, Hit kills its own process with SIGKILL when the
// STRAIT_CRASHPOINTS environment variable names the point, with the
// probability given there. See README.md for the spec format.
package crashpoint

// Point names one kill point. Hit takes a Point, so a caller outside this
// package can only pass one of the constants below or an untyped string
// literal; TestEveryPointHasOneCallSite rejects a literal at a call site.
type Point string

// EnvVar names the environment variable a crash build reads its kill points
// from.
const EnvVar = "STRAIT_CRASHPOINTS"

// HitMarker prefixes the line a crash build writes to stderr just before it
// kills itself, so the harness can count which point fired.
const HitMarker = "strait crashpoint hit: "

// Kill points on the job run path, in the order a run passes them.
const (
	// WorkerAfterClaim fires after the executor claimed a batch of runs from
	// the queue and before any of them is handed to the pool.
	WorkerAfterClaim Point = "worker.after_claim"
	// WorkerBeforeDispatch fires after the run moved to executing and before
	// the HTTP call to the endpoint.
	WorkerBeforeDispatch Point = "worker.before_dispatch"
	// WorkerAfterDispatch fires after the endpoint replied and before the
	// result is saved.
	WorkerAfterDispatch Point = "worker.after_dispatch"
	// WorkerBeforeComplete fires before the terminal completion write, for
	// every outcome (completed, failed, timed out, and the rest), so it also
	// fires when the write then fails and is retried.
	WorkerBeforeComplete Point = "worker.before_complete"
	// WorkerAfterComplete fires only after the terminal completion write
	// succeeded, for every outcome.
	WorkerAfterComplete Point = "worker.after_complete"
	// WorkerBeforeRetrySchedule fires before a retry is scheduled for a failed
	// attempt.
	WorkerBeforeRetrySchedule Point = "worker.before_retry_schedule"
	// WorkerAfterRetrySchedule fires after the retry row is written and before
	// the run moves back to queued.
	WorkerAfterRetrySchedule Point = "worker.after_retry_schedule"
)

// Kill points on the way of a run to a customer worker.
const (
	// WorkersAfterTaskRow fires after the row of a worker task is committed and before the process
	// that holds the worker's stream is told.
	WorkersAfterTaskRow Point = "workers.after_task_row"
	// WorkersAfterDeliveryClaim fires after a gateway claimed tasks and before any of them is queued
	// on its worker's stream.
	WorkersAfterDeliveryClaim Point = "workers.after_delivery_claim"
	// WorkersAfterSend fires after an assignment was written to a worker's stream.
	WorkersAfterSend Point = "workers.after_send"
	// WorkersAfterResultRow fires after a gateway stored a worker's answer in the task row and before
	// it tells the engine that waits for it.
	WorkersAfterResultRow Point = "workers.after_result_row"
)

// Kill points around the statements that move many runs.
const (
	// WorkerBeforeCompletionBatch fires when two or more finished runs were
	// gathered into one batch and its statement has not been sent.
	WorkerBeforeCompletionBatch Point = "worker.before_completion_batch"
	// WorkerAfterCompletionBatch fires after such a batch committed and before
	// any of the callers waiting on it is answered.
	WorkerAfterCompletionBatch Point = "worker.after_completion_batch"
	// WorkerBeforeHandoffBatch fires when a handoff worker took two or more
	// finished runs from its queue and has not handed them on to their
	// pipelines.
	WorkerBeforeHandoffBatch Point = "worker.before_handoff_batch"
	// SchedulerBeforeStaleMoves fires after the reaper decided where its stale
	// runs go and before the statement that moves them.
	SchedulerBeforeStaleMoves Point = "scheduler.before_stale_moves"
	// SchedulerAfterStaleMoves fires after the stale runs moved and before the
	// pipeline callbacks of the pass.
	SchedulerAfterStaleMoves Point = "scheduler.after_stale_moves"
)

// Kill points on the trigger and requeue paths, outside the worker.
const (
	// QueueBeforeEnqueueCommit fires inside an enqueue transaction, after the
	// run and its ready event are written and before the commit. An enqueue that
	// is a single statement has no such moment and does not reach it.
	QueueBeforeEnqueueCommit Point = "queue.before_enqueue_commit"
	// APIAfterIdempotencyCommit fires after a request that holds a pending
	// idempotency key succeeded inside a request transaction and that
	// transaction committed: the work and the key's saved result are both
	// durable, and the response has not been written.
	APIAfterIdempotencyCommit Point = "api.after_idempotency_commit"
	// APIBeforeIdempotencyComplete fires after a request that holds a pending
	// idempotency key succeeded without a request transaction, before the
	// result is saved on the key.
	APIBeforeIdempotencyComplete Point = "api.before_idempotency_complete"
	// QueueBeforeEnqueueExisting fires when a run already moved back to
	// queued is about to get its ready event, before the event is sent.
	QueueBeforeEnqueueExisting Point = "queue.before_enqueue_existing"
)

// Kill points on the pipeline transition and timer paths.
const (
	// PipelineRunCreated fires inside the transaction of a pipeline trigger, after the run, its
	// steps, its event and its timer were written and before its first job runs are.
	PipelineRunCreated Point = "pipeline.run_created"
	// PipelineBeforeStartReady fires inside a step transition, after the
	// finished steps are counted and before the job runs of the dependents that
	// became ready are created.
	PipelineBeforeStartReady Point = "pipeline.before_start_ready"
	// PipelineAfterValuesMoved fires after the large step values a pipeline transition needs were loaded and
	// uploaded, with no transaction open, and before the transaction that takes them begins.
	PipelineAfterValuesMoved Point = "pipeline.after_values_moved"
	// PipelineAfterEventsReceived fires inside the transaction that resumes a batch of event
	// waits, after the waits were marked received and their steps completed and before those
	// steps are counted and advanced.
	PipelineAfterEventsReceived Point = "pipeline.after_events_received"
	// PipelineAfterGateApproved fires inside the transaction of a decision, after the approval of a
	// cost gate was stored and its step released, and before the step starts its job. The decision
	// and the job run must commit together or not at all.
	PipelineAfterGateApproved Point = "pipeline.after_gate_approved"
	// PipelineUndoPlanned fires in the transaction of the undo timer, after the plan of the undo
	// was saved and before its first job runs are created.
	PipelineUndoPlanned Point = "pipeline.undo_planned"
	// PipelineUndoStepsStarted fires in the same kind of transaction, after the job runs of undo
	// steps were created and their steps marked running and before the commit.
	PipelineUndoStepsStarted Point = "pipeline.undo_steps_started"
	// PipelineUndoEnded fires there after the end of the undo was recorded and the retries that
	// waited for it were started, before the commit.
	PipelineUndoEnded Point = "pipeline.undo_ended"
	// TimersBeforeWaitedRunTimeout fires after an expired event wait is marked timed
	// out and before the run it holds is ended.
	TimersBeforeWaitedRunTimeout Point = "timers.before_waited_run_timeout"
	// TimersBeforeCommit fires in the transaction of a batch of pipeline timers, after
	// every timer in it took effect and before the commit.
	TimersBeforeCommit Point = "timers.before_commit"
	// WaitTimersBeforeCommit fires in the transaction of a batch of workflow wait timers,
	// after the waits were judged and their results read, before they are resolved and
	// committed.
	WaitTimersBeforeCommit Point = "timers.wait_before_commit"
)

// Kill points on the call of a code-first workflow run and the save of its steps.
const (
	// WorkflowBeforeCall fires after the engine read the run, its journal and its endpoint for a call it
	// claimed, and signed the call, before the request goes out: the customer has seen nothing.
	WorkflowBeforeCall Point = "workflows.before_call"
	// WorkflowAfterAnswer fires after the customer's endpoint answered a call, and so after every step the call
	// saved committed, before the end of the call is written: the run still holds the claim.
	WorkflowAfterAnswer Point = "workflows.after_answer"
	// WorkflowBeforeStepSave fires after a save of steps over HTTP was checked and before its rows are written:
	// the customer ran the steps, and uploaded any large result, and nothing of the save is in the journal.
	WorkflowBeforeStepSave Point = "workflows.before_step_save"
	// WorkflowAfterStepSave fires after the rows of a save over HTTP committed and before the client is answered.
	WorkflowAfterStepSave Point = "workflows.after_step_save"
)

// Kill points on the schedule fire path, both inside the fire transaction.
const (
	// SchedulerAfterScheduleAdvance fires after a batch with job fires moved its
	// schedules to their next times and before any fire is claimed or admitted.
	SchedulerAfterScheduleAdvance Point = "scheduler.after_schedule_advance"
	// SchedulerBeforeFireCommit fires after a batch claimed its fires and wrote
	// their runs, before the transaction commits.
	SchedulerBeforeFireCommit Point = "scheduler.before_fire_commit"
)

// Kill points on the delivery paths. A claim leases rows for a fixed time and the
// outcome write gives the lease back, so a kill between the two leaves the rows
// to the next claim after the lease expires.
const (
	// WebhookAfterClaim fires after a webhook delivery claim leased rows and
	// before any request for them starts.
	WebhookAfterClaim Point = "webhook.after_claim"
	// WebhookAfterSend fires after a webhook attempt got its answer, or its
	// error, and before the outcome is written. The endpoint has seen the request.
	WebhookAfterSend Point = "webhook.after_send"
	// NotificationAfterClaim fires after a claim leased notification deliveries
	// and before any is sent.
	NotificationAfterClaim Point = "notification.after_claim"
	// NotificationAfterSend fires after a notification was sent and before its
	// outcome is written.
	NotificationAfterSend Point = "notification.after_send"
	// LogDrainAfterClaim fires after a claim leased a log drain and before its
	// batch is read.
	LogDrainAfterClaim Point = "logdrain.after_claim"
	// LogDrainAfterSend fires after a log drain batch was sent and before its
	// cursor moves.
	LogDrainAfterSend Point = "logdrain.after_send"
)

// Kill points of the export to the analytics store.
const (
	// ExportAfterWriteDown fires after an export batch was written down and before
	// any of it is sent.
	ExportAfterWriteDown Point = "export.after_write_down"
	// ExportAfterInsert fires after the analytics store answered an insert of a
	// batch and before the batch is marked. A batch of several tables reaches it
	// once for each.
	ExportAfterInsert Point = "export.after_insert"
)

// Names returns every kill point, in run path order.
func Names() []Point {
	return []Point{
		WorkerAfterClaim,
		WorkerBeforeDispatch,
		WorkersAfterTaskRow,
		WorkersAfterDeliveryClaim,
		WorkersAfterSend,
		WorkersAfterResultRow,
		WorkerAfterDispatch,
		WorkerBeforeComplete,
		WorkerAfterComplete,
		WorkerBeforeRetrySchedule,
		WorkerAfterRetrySchedule,
		QueueBeforeEnqueueCommit,
		APIAfterIdempotencyCommit,
		APIBeforeIdempotencyComplete,
		QueueBeforeEnqueueExisting,
		WorkerBeforeCompletionBatch,
		WorkerAfterCompletionBatch,
		WorkerBeforeHandoffBatch,
		SchedulerBeforeStaleMoves,
		SchedulerAfterStaleMoves,
		PipelineAfterEventsReceived,
		PipelineRunCreated,
		PipelineAfterGateApproved,
		PipelineBeforeStartReady,
		PipelineAfterValuesMoved,
		PipelineUndoPlanned,
		PipelineUndoStepsStarted,
		PipelineUndoEnded,
		TimersBeforeWaitedRunTimeout,
		TimersBeforeCommit,
		WaitTimersBeforeCommit,
		WorkflowBeforeCall,
		WorkflowBeforeStepSave,
		WorkflowAfterStepSave,
		WorkflowAfterAnswer,
		SchedulerAfterScheduleAdvance,
		SchedulerBeforeFireCommit,
		WebhookAfterClaim,
		WebhookAfterSend,
		NotificationAfterClaim,
		NotificationAfterSend,
		LogDrainAfterClaim,
		LogDrainAfterSend,
		ExportAfterWriteDown,
		ExportAfterInsert,
	}
}
