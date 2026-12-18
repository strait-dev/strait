package worker

import (
	"context"
	"time"

	"strait/internal/domain"
)

type (
	workerDispatchMode    string
	workerDispatchOutcome string
	workerRetryReason     string
	dispatchMode          string
	dispatchOutcome       string
	snoozeSkippedReason   string
	responseStatusClass   string
)

const (
	workerDispatchModeGRPC       workerDispatchMode    = "grpc"
	workerDispatchModeHTTP       workerDispatchMode    = "http"
	workerDispatchOutcomeSuccess workerDispatchOutcome = "success"
	workerDispatchOutcomeError   workerDispatchOutcome = "error"
	workerDispatchOutcomeTimeout workerDispatchOutcome = "timeout"
	// workerDispatchOutcomeNone is a dispatch that is not counted: its run was canceled, so it neither worked nor failed.
	workerDispatchOutcomeNone workerDispatchOutcome = ""

	workerRetryReasonDispatcherUnconfigured workerRetryReason = "dispatcher_unconfigured"
	workerRetryReasonTimeout                workerRetryReason = "timeout"
	workerRetryReasonCancelled              workerRetryReason = "cancelled"
	workerRetryReasonNoWorker               workerRetryReason = "no_worker"
	workerRetryReasonDispatchError          workerRetryReason = "dispatch_error"
	workerRetryReasonWorkerFailure          workerRetryReason = "worker_failure"

	dispatchModeHTTP       dispatchMode    = "http"
	dispatchOutcomeSuccess dispatchOutcome = "success"
	dispatchOutcomeError   dispatchOutcome = "error"

	snoozeSkippedReasonLocked   snoozeSkippedReason = "locked"
	snoozeSkippedReasonConflict snoozeSkippedReason = "conflict"

	responseStatusClassUnknown responseStatusClass = "unknown"
)

// recordSnoozeSkipped increments the counter that tracks snooze no-ops
// caused by row-lock contention (reason="locked") or by the run having
// already moved past the expected from-status (reason="conflict"). The
// from label is the status the snooze was attempting to transition out of.
func recordSnoozeSkipped(ctx context.Context, from string, reason snoozeSkippedReason) {
	workerMetrics.Load().snoozeSkipped.Add(ctx, 1, workerOptions.snoozeFor(from, string(reason)).add...)
}

// recordWorkerDispatch records one attempt of a job run, from its dispatch until its outcome is settled. The fallback
// call belongs to the attempt. StraitWorkerDispatchErrorRateHigh reads it.
func recordWorkerDispatch(ctx context.Context, mode workerDispatchMode, outcome workerDispatchOutcome, started time.Time) {
	if started.IsZero() || outcome == workerDispatchOutcomeNone {
		return
	}
	workerMetrics.Load().dispatchDuration.Record(ctx, time.Since(started).Seconds(),
		workerOptions.dispatchFor(string(mode), string(outcome)).record...)
}

func recordWorkerRetry(ctx context.Context, reason workerRetryReason) {
	workerMetrics.Load().retries.Add(ctx, 1, workerOptions.retryFor(string(reason)).add...)
}

// recordLateWorkerResult counts a worker result that arrived after its run had
// ended, by the state it ended in.
func recordLateWorkerResult(ctx context.Context, state domain.RunStateName) {
	workerMetrics.Load().lateResults.Add(ctx, 1, workerOptions.lateFor(string(state)).add...)
}

func recordCanceledBeforeSend(ctx context.Context, mode string, call sendCall) {
	workerMetrics.Load().canceledBeforeSend.Add(ctx, 1, workerOptions.canceledFor(mode, string(call)).add...)
}

func recordWorkerPool(ctx context.Context, mode dispatchMode, active, idle int64) {
	opts := workerOptions.poolFor(string(mode)).record
	m := workerMetrics.Load()
	m.poolActive.Record(ctx, active, opts...)
	m.poolIdle.Record(ctx, idle, opts...)
}

func recordHeartbeatLag(ctx context.Context, lag time.Duration) {
	if lag <= 0 {
		return
	}
	workerMetrics.Load().heartbeatLag.Record(ctx, lag.Seconds())
}

func recordDispatchAttempt(ctx context.Context, mode dispatchMode, outcome dispatchOutcome) {
	recordDispatchAttemptWithReason(ctx, mode, outcome, domain.FailureReasonNone)
}

// recordDispatchAttemptWithReason counts one attempt. reason is one of the
// bounded failure reasons (never a URL or message); a success has none.
func recordDispatchAttemptWithReason(ctx context.Context, mode dispatchMode, outcome dispatchOutcome, reason domain.FailureReason) {
	label := string(reason)
	if reason == domain.FailureReasonNone {
		label = "none"
	}
	workerMetrics.Load().dispatchAttempts.Add(ctx, 1,
		workerOptions.attemptFor(string(mode), string(outcome), label).add...)
}

func recordDispatchPayloadBytes(ctx context.Context, mode dispatchMode, size int) {
	workerMetrics.Load().payloadBytes.Record(ctx, int64(size),
		workerOptions.payloadFor(string(mode)).record...)
}

func recordDispatchResponseStatus(ctx context.Context, mode dispatchMode, statusCode int) {
	workerMetrics.Load().responseStatus.Add(ctx, 1,
		workerOptions.responseFor(string(mode), string(statusClass(statusCode))).add...)
}

func statusClass(statusCode int) responseStatusClass {
	if statusCode < 100 || statusCode > 599 {
		return responseStatusClassUnknown
	}
	return responseStatusClass(string(rune('0'+statusCode/100)) + "xx")
}
