// Package crashpoint marks named kill points on the run path for the crash
// harness in internal/crash.
//
// In a normal build Hit is an empty function that the compiler inlines away.
// Built with -tags crash, Hit kills its own process with SIGKILL when the
// STRAIT_CRASHPOINTS environment variable names the point, with the
// probability given there. See README.md for the spec format.
package crashpoint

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
	WorkerAfterClaim = "worker.after_claim"
	// WorkerBeforeDispatch fires after the run moved to executing and before
	// the HTTP call to the endpoint.
	WorkerBeforeDispatch = "worker.before_dispatch"
	// WorkerAfterDispatch fires after the endpoint replied and before the
	// result is saved.
	WorkerAfterDispatch = "worker.after_dispatch"
	// WorkerBeforeComplete fires inside the terminal completion write, before
	// the transaction that saves the final state.
	WorkerBeforeComplete = "worker.before_complete"
	// WorkerAfterComplete fires after the terminal completion write committed.
	WorkerAfterComplete = "worker.after_complete"
	// WorkerBeforeRetrySchedule fires before a retry is scheduled for a failed
	// attempt.
	WorkerBeforeRetrySchedule = "worker.before_retry_schedule"
	// WorkerAfterRetrySchedule fires after the retry row is written and before
	// the run moves back to queued.
	WorkerAfterRetrySchedule = "worker.after_retry_schedule"
)

// Kill points on the trigger and requeue paths, outside the worker.
const (
	// QueueBeforeReadyEvent fires inside the enqueue transaction, after the
	// run row is written and before its PgQue ready event is sent.
	QueueBeforeReadyEvent = "queue.before_ready_event"
	// APIBeforeIdempotencyComplete fires after a request that holds a pending
	// idempotency key succeeded and before its result is saved on the key.
	APIBeforeIdempotencyComplete = "api.before_idempotency_complete"
	// QueueBeforeEnqueueExisting fires when a run already moved back to
	// queued is about to get its ready event, before the event is sent.
	QueueBeforeEnqueueExisting = "queue.before_enqueue_existing"
)

// Names returns every kill point, in run path order.
func Names() []string {
	return []string{
		WorkerAfterClaim,
		WorkerBeforeDispatch,
		WorkerAfterDispatch,
		WorkerBeforeComplete,
		WorkerAfterComplete,
		WorkerBeforeRetrySchedule,
		WorkerAfterRetrySchedule,
		QueueBeforeReadyEvent,
		APIBeforeIdempotencyComplete,
		QueueBeforeEnqueueExisting,
	}
}
