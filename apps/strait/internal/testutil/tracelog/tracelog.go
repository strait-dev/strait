// Package tracelog records what a test saw the real code do, and asks the model
// checker whether the TLA+ model of that code allows it.
package tracelog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
)

// ErrNotAllowed reports a recorded run that is not a behavior of the model, or
// one that breaks a promise of its configuration.
var ErrNotAllowed = errors.New("the model does not allow the recorded run")

// State is the variables of the model the test can read, by their names in the
// model. A variable that is left out may have any value.
type State map[string]any

// Log is the steps of one run of the real code, in one order. The zero value is
// ready to use, and a Log is safe for concurrent use.
type Log struct {
	mu    sync.Mutex
	steps []step
}

// step is one line of the trace, in the format everystate reads.
type step struct {
	Action string `json:"action,omitempty"`
	Params []any  `json:"params,omitempty"`
	State  State  `json:"state,omitempty"`
}

// See records the state without a step: the state a run starts from, the state
// after a call that must change nothing, or the state that steps running at the
// same time left behind.
func (l *Log) See(state State) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.steps = append(l.steps, step{State: maps.Clone(state)})
}

// Do runs one step of the code and records it with the state it returns. It
// holds the log while do runs, so the order of the lines is the order of the
// steps, whichever goroutine makes them. A step that returns an error is not
// recorded.
func (l *Log) Do(action string, do func() (State, error), params ...any) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	state, err := do()
	if err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	l.steps = append(l.steps, step{Action: action, Params: slices.Clone(params), State: maps.Clone(state)})
	return nil
}

// JSONLines is the recorded run, one step a line.
func (l *Log) JSONLines() ([]byte, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	for i, s := range l.steps {
		if err := enc.Encode(s); err != nil {
			return nil, fmt.Errorf("encode step %d: %w", i+1, err)
		}
	}
	return out.Bytes(), nil
}

// Model is the model a run is checked against.
type Model struct {
	// Spec is the path of the .tla file.
	Spec string
	// Config is the path of the configuration. Empty is the one beside Spec
	// with the same name.
	Config string
	// Hidden is the most steps of the model that may happen before a line
	// without being in the log, such as the ones of one transaction that the
	// model splits.
	Hidden int
}

// ErrNoChecker reports that everystate is not installed.
var ErrNoChecker = errors.New("no model checker")

// Check asks the model checker whether the model allows the recorded run, for a
// test that expects a refusal: the error wraps ErrNotAllowed then, and
// ErrNoChecker without everystate. dir holds the trace.
func Check(ctx context.Context, dir string, l *Log, m Model) error {
	checker, err := findChecker()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrNoChecker, err)
	}
	return check(ctx, checker, filepath.Join(dir, "trace.jsonl"), l, m)
}

// Conform fails the test when the model does not allow the recorded run. It
// skips the test when the model checker is not installed, and fails it in CI,
// where a check that does not run must not pass.
func Conform(tb testing.TB, l *Log, m Model) {
	tb.Helper()
	checker, err := findChecker()
	if err != nil {
		if os.Getenv("CI") != "" {
			tb.Fatalf("no model checker in CI: %v", err)
			return
		}
		tb.Skipf("not checked against the model: %v", err)
		return
	}
	// A check in a clean up still runs: the context of the test ends before its clean ups.
	if err := check(context.WithoutCancel(tb.Context()), checker, filepath.Join(tb.TempDir(), "trace.jsonl"), l, m); err != nil {
		tb.Errorf("%s: %v", filepath.Base(m.Spec), err)
	}
}

// findChecker finds everystate as scripts/check-specs.sh does.
func findChecker() (string, error) {
	name := os.Getenv("EVERYSTATE")
	if name == "" {
		name = "everystate"
	}
	path, err := exec.LookPath(name)
	if err != nil {
		return "", fmt.Errorf("install everystate at the version in scripts/check-specs.sh: %w", err)
	}
	return path, nil
}

// The exit statuses of everystate conform for a run the model refuses.
const (
	exitInvariant = 12
	exitProperty  = 13
	exitNoMatch   = 20
)

func check(ctx context.Context, checker, traceFile string, l *Log, m Model) error {
	trace, err := l.JSONLines()
	if err != nil {
		return err
	}
	if len(trace) == 0 {
		return errors.New("the log is empty")
	}
	if err := os.WriteFile(traceFile, trace, 0o600); err != nil {
		return fmt.Errorf("write the trace: %w", err)
	}
	args := []string{"conform", "-stutter", "-hidden", strconv.Itoa(m.Hidden), "-trace", traceFile}
	if m.Config != "" {
		args = append(args, "-config", m.Config)
	}
	out, err := exec.CommandContext(ctx, checker, append(args, m.Spec)...).CombinedOutput()
	if err == nil {
		return nil
	}
	if exit, ok := errors.AsType[*exec.ExitError](err); ok &&
		slices.Contains([]int{exitInvariant, exitProperty, exitNoMatch}, exit.ExitCode()) {
		err = ErrNotAllowed
	}
	return fmt.Errorf("%w\n%s\nthe recorded run:\n%s", err, out, trace)
}
