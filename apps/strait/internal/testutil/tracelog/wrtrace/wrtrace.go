// Package wrtrace records what a test saw become of a worker's answer and of the run it answers, in the names
// of specs/workerresult, for everystate conform. It is a wftrace recorder whose changes name the variables of
// that model. A claim of the run and its task have one number there, counted from 1.
package wrtrace

import (
	"path/filepath"
	"strconv"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// Model is specs/workerresult for a test whose package is up directories below apps/strait.
func Model(up, hidden int) tracelog.Model {
	parts := make([]string, 0, up+3)
	for range up {
		parts = append(parts, "..")
	}
	parts = append(parts, "specs", "workerresult", "WorkerResult.tla")
	return tracelog.Model{Spec: filepath.Join(parts...), Hidden: hidden}
}

// OnLastAttempt is m under WorkerResultLastAttempt.cfg, where the first claim of the run is on its last attempt:
// the model of a test that seeds a run on the last attempt it has.
func OnLastAttempt(m tracelog.Model) tracelog.Model {
	m.Config = filepath.Join(filepath.Dir(m.Spec), "WorkerResultLastAttempt.cfg")
	return m
}

// The states of a task in the model: open is assigned or accepted, recorded is result_received or
// finalizing, given_up closed without an answer and closed with one.
const (
	None     = "none"
	Open     = "open"
	Recorded = "recorded"
	GivenUp  = "given_up"
	Closed   = "closed"
)

// New starts a recorder at the start of the model: a queued run on its first attempt, for its first claim,
// with no task and no engine waiting.
func New(start ...wftrace.Change) *wftrace.Recorder {
	return wftrace.New(wftrace.Vars{}, append([]wftrace.Change{
		Run("queued"), Attempt(1), Claim(1), Waits(),
		// The functions over the claims start with the key that lets a line name only some claims.
		wftrace.Set("task", partial()), wftrace.Set("taskAttempt", partial()), wftrace.Set("applied", partial()),
	}, start...)...)
}

// partial is a function of the model that may have more keys than the line names.
func partial() map[string]any { return map[string]any{"...": 0} }

// Run sets runs.state.
func Run(state string) wftrace.Change { return wftrace.Set("run", state) }

// Attempt sets runs.attempt.
func Attempt(n int) wftrace.Change { return wftrace.Set("attempt", n) }

// Claim sets the claim that holds the run or will take it.
func Claim(n int) wftrace.Change { return wftrace.Set("claim", n) }

// Task sets the task of a claim.
func Task(claim int, state string) wftrace.Change {
	return wftrace.SetKey("task", strconv.Itoa(claim), state)
}

// TaskAttempt sets the attempt the task of a claim was written for.
func TaskAttempt(claim, attempt int) wftrace.Change {
	return wftrace.SetKey("taskAttempt", strconv.Itoa(claim), attempt)
}

// Waits sets the claims whose engine waits for the answer.
func Waits(claims ...int) wftrace.Change {
	set := make([]any, len(claims))
	for i, c := range claims {
		set[i] = c
	}
	return wftrace.Set("waits", set)
}

// Applied sets how often the answer of a claim moved the run.
func Applied(claim, times int) wftrace.Change {
	return wftrace.SetKey("applied", strconv.Itoa(claim), times)
}
