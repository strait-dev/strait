package workers

import (
	"encoding/json"
	"log/slog"
	"time"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// workerReport is the outcome of one assignment in the words of the worker, from a TaskResult or from an
// in-flight task of a registration. The two messages name a success differently on the wire, so each has its
// own reader, and nothing behind them compares a status as text.
type workerReport struct {
	// field is the message or field the report came in, for the text of a refusal.
	field      string
	runID      string
	taskID     string
	attempt    int
	claim      int64
	durationMS int64

	status    workertask.Status
	reason    workerv1.FailureReason
	failure   string
	output    []byte
	outputRef *workerv1.ValueRef
	declared  *workerv1.DeclaredError
	// outcome is set for the answer to a workflow call.
	outcome *workerv1.WorkflowOutcome
}

const (
	resultReportField   = "task_result"
	inFlightReportField = "registration.in_flight_tasks"
)

// resultStatus reads TaskResult.status. It is false for a word that is no status. The statuses only the server
// gives are a failure when a worker names them, so the run ends at once instead of waiting out its lease for
// a result that was dropped (PROTO-020). A result without a status stays one, and is a failure too.
func resultStatus(word string) (status workertask.Status, known bool) {
	switch status := workertask.Status(word); status {
	case workertask.StatusNone, workertask.StatusSuccess, workertask.StatusFailed, workertask.StatusAbandoned, workertask.StatusRefused:
		return status, true
	case workertask.StatusDeclared, workertask.StatusReference:
		return workertask.StatusFailed, true
	default:
		return workertask.StatusFailed, false
	}
}

// inFlightStatus reads InFlightTask.status. It is false for a task that has no outcome yet.
func inFlightStatus(word string) (status workertask.Status, ended bool) {
	switch status := workertask.Status(word); status {
	case inFlightCompleted:
		return workertask.StatusSuccess, true
	case workertask.StatusFailed, workertask.StatusAbandoned, workertask.StatusRefused:
		return status, true
	default:
		return workertask.StatusNone, false
	}
}

const (
	// inFlightCompleted is how a registration names a task that succeeded.
	inFlightCompleted = "completed"
	// inFlightRunning is the status of an in-flight task whose worker still works on it. Every status that
	// names no outcome is treated the same.
	inFlightRunning = "running"
)

// reportOfResult reads a TaskResult. It does not change the message.
func reportOfResult(tr *workerv1.TaskResult) workerReport {
	status, _ := resultStatus(tr.GetStatus())
	return workerReport{
		field: resultReportField,
		runID: tr.GetRunId(), taskID: tr.GetAssignmentId(), attempt: int(tr.GetAttempt()), claim: tr.GetClaimGeneration(),
		durationMS: tr.GetDurationMs(),
		status:     status, reason: tr.GetFailureReason(), failure: tr.GetErrorMessage(),
		output: tr.GetOutputJson(), outputRef: tr.GetOutputRef(), declared: tr.GetDeclaredError(), outcome: tr.GetWorkflowOutcome(),
	}
}

// reportOfInFlight reads what an in-flight task reports. It is false for a task that has no outcome yet.
func reportOfInFlight(t *workerv1.InFlightTask) (workerReport, bool) {
	report := workerReport{
		field: inFlightReportField,
		runID: t.GetRunId(), taskID: t.GetAssignmentId(), attempt: int(t.GetAttempt()), claim: t.GetClaimGeneration(),
		reason: t.GetFailureReason(), declared: t.GetDeclaredError(),
	}
	if outcome := t.GetWorkflowOutcome(); outcome != nil && t.GetStatus() != inFlightRunning {
		// A workflow call that ended: its outcome says how, and the status says nothing more.
		report.status, report.outcome = workertask.StatusSuccess, outcome
		report.output, report.outputRef, report.failure = t.GetOutputJson(), t.GetOutputRef(), t.GetErrorMessage()
		return report, true
	}
	status, ended := inFlightStatus(t.GetStatus())
	if !ended {
		return workerReport{}, false
	}
	report.status = status
	if status == workertask.StatusSuccess {
		report.output, report.outputRef = t.GetOutputJson(), t.GetOutputRef()
	} else {
		report.failure = t.GetErrorMessage()
	}
	return report, true
}

// taskAnswer is the outcome of one assignment as the server stores it and hands it to the dispatch that
// waits: a report the server has judged. It shares no memory with the message it came in.
type taskAnswer struct {
	runID      string
	taskID     string
	attempt    int
	claim      int64
	durationMS int64

	status  workertask.Status
	failure string
	// output is JSON: what customer code returned, the stored form of a reference, a declared error, or the
	// outcome document of a workflow call.
	output json.RawMessage
	// ackedAt is when the worker acknowledged the task, when that is not written yet.
	ackedAt time.Time
}

// judgeReport gives a report the status it is stored with, and returns what the worker has to be told of its
// output, or nil.
func judgeReport(workerID string, r workerReport) (taskAnswer, *workerv1.ErrorDetail) {
	answer := taskAnswer{runID: r.runID, taskID: r.taskID, attempt: r.attempt, claim: r.claim, durationMS: r.durationMS}
	if r.outcome != nil {
		refusal := answer.judgeWorkflow(r)
		return answer, refusal
	}
	answer.status = endedStatus(r.status, r.reason)
	// Capped so a worker can't bloat DB rows or page logs.
	answer.failure = truncateWithMarker(r.failure, maxErrorMsgBytes)

	refusal := refuseOutput(r)
	if answer.status != workertask.StatusSuccess {
		if declared := r.status == workertask.StatusFailed && answer.declare(r); !declared && refusal == nil {
			// The output of a failed call is never read, so one the server does not take is only dropped.
			answer.output = copyJSONBytes(r.output)
		}
		return answer, nil
	}
	switch {
	case refusal != nil:
		// The same call would return the same output again.
		answer.status, answer.failure = workertask.StatusRefused, refusal.GetMessage()
	case r.outputRef != nil:
		answer.refer(r.outputRef)
	case len(r.output) > 0 && !json.Valid(r.output):
		slog.Warn("grpc task result: invalid output_json for success result - treating as failure",
			fieldWorkerID, workerID,
			"run_id", r.runID,
		)
		answer.fail(invalidWorkerOutputError)
	default:
		answer.output = copyJSONBytes(r.output)
	}
	return answer, refusal
}

// fail makes the answer a failure of the server's.
func (a *taskAnswer) fail(text string) {
	a.status, a.failure, a.output = workertask.StatusFailed, text, nil
}

// unstorable makes the answer a failure whose text the database takes. Only the text is lost: a permanent
// failure stays one, and so does an abandoned call, which counts differently from a failed one.
func (a *taskAnswer) unstorable() {
	status := workertask.StatusFailed
	switch a.status {
	case workertask.StatusAbandoned, workertask.StatusRefused:
		status = a.status
	case workertask.StatusDeclared:
		if declared := a.result().DeclaredError(); declared != nil && !declared.Retries() {
			// Without the error the status that still stops the retries is this one.
			status = workertask.StatusRefused
		}
	case workertask.StatusNone, workertask.StatusFailed, workertask.StatusSuccess, workertask.StatusReference:
	}
	a.status, a.failure, a.output = status, unstorableWorkerResultError, nil
}

// result is the answer as the dispatch and the finalizer take it. It names the assignment it closes.
func (a *taskAnswer) result() workertask.Result {
	return workertask.Result{AssignmentID: a.taskID, Status: a.status, Error: a.failure, Output: a.output}
}

// row is the answer as it is stored. gatewayID is empty for a stream of this process only.
func (a *taskAnswer) row(workerID, projectID, gatewayID string) store.WorkerAnswer {
	var ackedFor time.Duration
	if !a.ackedAt.IsZero() {
		ackedFor = max(time.Since(a.ackedAt), time.Microsecond)
	}
	return store.WorkerAnswer{
		TaskID: a.taskID, WorkerID: workerID, ProjectID: projectID, RunID: a.runID,
		Attempt: a.attempt, Claim: a.claim, GatewayID: gatewayID,
		Status: string(a.status), Error: a.failure, Output: a.output, DurationMS: a.durationMS, AckedFor: ackedFor,
	}
}

func copyJSONBytes(in []byte) json.RawMessage {
	if len(in) == 0 {
		return nil
	}
	out := make([]byte, len(in))
	copy(out, in)
	return json.RawMessage(out)
}

// refer gives a success that answers with a reference the status and the stored form of it. The reference is
// well formed.
func (a *taskAnswer) refer(ref *workerv1.ValueRef) {
	encoded, err := json.Marshal(valueRefOf(ref))
	if err != nil {
		a.fail(invalidWorkerOutputError)
		return
	}
	a.status, a.output = workertask.StatusReference, encoded
}

// declare gives a failure the status and the stored form of the error its handler declared. It is false for
// an error that cannot be read: that declares nothing, and the answer stays what its failure reason makes it.
func (a *taskAnswer) declare(r workerReport) bool {
	if r.declared == nil {
		return false
	}
	declared, err := domain.NewDeclaredError(domain.DeclaredError{
		Type: r.declared.GetType(), Message: r.declared.GetMessage(), Retry: r.declared.Retry,
		RetryAfterMs: r.declared.GetRetryAfterMs(), Data: r.declared.GetDataJson(),
	})
	if err != nil || declared == nil {
		slog.Warn("grpc task result: unreadable declared error", "run_id", r.runID, fieldError, err)
		return false
	}
	encoded, err := json.Marshal(declared)
	if err != nil {
		slog.Warn("grpc task result: declared error not encoded", "run_id", r.runID, fieldError, err)
		return false
	}
	a.status, a.output = workertask.StatusDeclared, encoded
	a.failure = truncateWithMarker(declared.Error(), maxErrorMsgBytes)
	return true
}
