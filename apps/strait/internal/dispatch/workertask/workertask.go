// Package workertask holds the result of one task a connected worker ran. It is
// part of dispatch's contract, in a package of its own so the worker plane can
// build it without importing dispatch.
package workertask

import (
	"encoding/json"
	"fmt"

	"strait/internal/domain"
)

// StatusSuccess is the status of a task that succeeded. Every other status is a
// failure.
const StatusSuccess = "success"

// StatusAbandoned is the status of a task its worker gave up without an answer,
// as it reports on reconnect for work it lost. The attempt failed by a crash.
const StatusAbandoned = "abandoned"

// StatusRefused is the status of a task that can never succeed as it is: its worker said that a retry
// cannot help, the server does not take the output of it, or the assignment is too large to be sent.
// The run fails without another attempt.
const StatusRefused = "refused"

// StatusDeclared is the status of a task that failed with an error its handler declared. Output holds
// the error, see DeclaredError.
const StatusDeclared = "declared"

// Result is what a worker answered for one assignment.
type Result struct {
	// AssignmentID names the worker task the result closes. It is empty when
	// there is none to close.
	AssignmentID string
	Status       string
	// Error is the worker's own message.
	Error string
	// Output is what customer code returned, or the declared error. It means nothing with any other
	// status.
	Output json.RawMessage
}

// Succeeded reports that the task succeeded.
func (r Result) Succeeded() bool { return r.Status == StatusSuccess }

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
	case r.Status == "":
		return "worker returned malformed or empty result"
	case r.Status == StatusRefused:
		return "the worker said that a retry cannot help, without an error message"
	default:
		return fmt.Sprintf("worker reported terminal status %q without error message", r.Status)
	}
}
