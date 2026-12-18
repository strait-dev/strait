package tracelog

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
)

// Until is a copy of the log that ends with the first step of that name, or a copy of all of it when
// there is none.
func (l *Log) Until(action string) *Log {
	l.mu.Lock()
	defer l.mu.Unlock()
	end := len(l.steps)
	if i := slices.IndexFunc(l.steps, func(s step) bool { return s.Action == action }); i >= 0 {
		end = i + 1
	}
	return &Log{steps: slices.Clone(l.steps[:end])}
}

// WithLast is a copy of the log in which change has changed the state of the last lines. A test makes
// the run of code that does the wrong thing this way, to show that the model refuses it.
func (l *Log) WithLast(lines int, change func(State)) *Log {
	l.mu.Lock()
	defer l.mu.Unlock()
	changed := &Log{steps: slices.Clone(l.steps)}
	for i := max(len(changed.steps)-lines, 0); i < len(changed.steps); i++ {
		changed.steps[i].State = maps.Clone(changed.steps[i].State)
		change(changed.steps[i].State)
	}
	return changed
}

// Refused fails the test unless the model refuses the recorded run. Without the model checker it does
// what Conform does.
func Refused(tb testing.TB, l *Log, m Model) {
	tb.Helper()
	err := Check(context.WithoutCancel(tb.Context()), tb.TempDir(), l, m)
	switch {
	case errors.Is(err, ErrNoChecker):
		Conform(tb, l, m)
	case err == nil:
		tb.Errorf("%s allows a run it must refuse", m.Spec)
	case !errors.Is(err, ErrNotAllowed):
		tb.Errorf("%s: %v", m.Spec, err)
	}
}
