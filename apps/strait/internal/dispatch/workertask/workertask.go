// Package workertask holds the result of one task a connected worker ran. It is
// part of dispatch's contract, in a package of its own so the worker plane can
// build it without importing dispatch.
package workertask

import (
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
)

// Status says how one task of a worker ended, as the server stores it. It is not the status of the wire: the
// worker plane reads those into it.
type Status string

const (
	// StatusNone is the status of a result that names none. It is a failure.
	StatusNone Status = ""
	// StatusSuccess is the status of a task that succeeded. Every other status but StatusReference is a
	// failure.
	StatusSuccess Status = "success"
	// StatusFailed is the status of a task that failed for no reason the others name.
	StatusFailed Status = "failed"
	// StatusReference is the status of a task that succeeded with a reference to a value its run uploaded.
	// Output holds the reference, see OutputRef.
	StatusReference Status = "reference"
	// StatusAbandoned is the status of a task its worker gave up without an answer,
	// as it reports on reconnect for work it lost. The attempt failed by a crash.
	StatusAbandoned Status = "abandoned"
	// StatusRefused is the status of a task that can never succeed as it is: its worker said that a retry
	// cannot help, the server does not take the output of it, or the assignment is too large to be sent.
	// The run fails without another attempt.
	StatusRefused Status = "refused"
	// StatusDeclared is the status of a task that failed with an error its handler declared. Output holds
	// the error, see DeclaredError.
	StatusDeclared Status = "declared"
)

// Result is what a worker answered for one assignment.
type Result struct {
	// AssignmentID names the worker task the result closes. It is empty when
	// there is none to close.
	AssignmentID string
	Status       Status
	// Error is the worker's own message.
	Error string
	// Output is what customer code returned, a reference to it, or the declared error. It means nothing with any other
	// status.
	Output json.RawMessage
}

// Succeeded reports that the task succeeded.
func (r Result) Succeeded() bool { return r.Status == StatusSuccess || r.Status == StatusReference }

// OutputRef returns the reference of a task with StatusReference, and nil for any other.
func (r Result) OutputRef() (*domain.ValueRef, error) {
	if r.Status != StatusReference {
		return nil, nil //nolint:nilnil // most tasks answer with the output itself
	}
	ref, err := domain.ParseValueRef(r.Output)
	if err != nil {
		return nil, err
	}
	return &ref, nil
}

// DeclaredError returns the typed error of a task with StatusDeclared, or nil.
func (r Result) DeclaredError() *domain.DeclaredError {
	if r.Status != StatusDeclared {
		return nil
	}
	var declared domain.DeclaredError
	if err := json.Unmarshal(r.Output, &declared); err != nil || declared.Type == "" {
		return nil //nolint:nilerr // an error that cannot be read declares nothing
	}
	return &declared
}

// FailureMessage says why a task that did not succeed failed.
func (r Result) FailureMessage() string {
	switch {
	case r.Error != "":
		return r.Error
	case r.Status == StatusNone:
		return "worker returned malformed or empty result"
	case r.Status == StatusRefused:
		return "the worker said that a retry cannot help, without an error message"
	default:
		return fmt.Sprintf("worker reported terminal status %q without error message", r.Status)
	}
}

// WorkflowCall is one call of a workflow run that a worker makes. The workflow engine builds it; the worker
// plane sends it to a connected worker that serves Workflow in CodeVersion, as TaskAssignment.workflow_call,
// and returns what the worker answered. The answer of a worker that ended the call has the outcome in Output:
// the JSON document an HTTP call answers with (schema outcome), with the output of the run in it.
type WorkflowCall struct {
	// Run names the run and its claim: ID, ProjectID, QueueName, Attempt, ClaimGeneration, Payload or
	// PayloadRef, DeadlineAt and Metadata.
	Run *domain.JobRun
	// EnvironmentID is the environment of the run. A worker bound to another one does not get the call.
	EnvironmentID         string
	Workflow, CodeVersion string
	// IdempotencyKey is the same on every call of the run.
	IdempotencyKey string
	// Timeout is how long the engine waits for the answer, which the call token outlives by its grace.
	Timeout time.Duration
	// MaxSteps is the most rows the journal of the run may hold, which the call token carries.
	MaxSteps int
	// Cleanup marks the call of a cleanup run, which the call token carries: it saves only steps of type cleanup.
	Cleanup bool
	// Call is the encoded workerv1.WorkflowCall.
	Call []byte
}
