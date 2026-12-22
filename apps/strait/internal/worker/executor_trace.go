package worker

import (
	"strings"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

type executionTraceMode string

const (
	executionTraceOff    executionTraceMode = "off"
	executionTraceErrors executionTraceMode = "errors"
	executionTraceFull   executionTraceMode = "full"
)

func normalizeExecutionTraceMode(mode string) executionTraceMode {
	switch executionTraceMode(strings.ToLower(strings.TrimSpace(mode))) {
	case executionTraceErrors:
		return executionTraceErrors
	case executionTraceFull:
		return executionTraceFull
	default:
		return executionTraceOff
	}
}

func (e *Executor) shouldPersistExecutionTrace(status domain.RunStateName, execTrace *domain.ExecutionTrace) bool {
	if execTrace == nil {
		return false
	}
	switch e.executionTraceMode {
	case executionTraceFull:
		return true
	case executionTraceErrors:
		return status != domain.RunStateCompleted
	default:
		return false
	}
}

func (e *Executor) addExecutionTrace(fields *store.RunFields, status domain.RunStateName, execTrace *domain.ExecutionTrace) {
	if e.shouldPersistExecutionTrace(status, execTrace) {
		fields.DispatchTrace = execTrace
	}
}

func populateExecutionTraceRunTimings(execTrace *domain.ExecutionTrace, run *domain.JobRun, executeStart, traceEnd time.Time) {
	if execTrace == nil {
		return
	}
	execTrace.TotalMs = durationMillisecondsAtLeastOne(traceEnd.Sub(executeStart))
	if run == nil {
		return
	}
	execTrace.QueueWaitMs = durationMillisecondsAtLeastOne(runQueueWaitUntil(run, executeStart))
	execTrace.DequeueMs = durationMillisecondsAtLeastOne(runDequeueDurationUntil(run, executeStart))
}
