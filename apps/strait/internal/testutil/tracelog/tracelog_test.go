package tracelog

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

func TestLogKeepsOneOrder(t *testing.T) {
	t.Parallel()

	t.Run("SPECS-030 a line holds the action, its arguments and the state after it", func(t *testing.T) {
		t.Parallel()
		var l Log
		l.See(State{"wait": "open"})
		require.NoError(t, l.Do("Close", func() (State, error) { return State{"wait": "<closed>"}, nil }, "r1", 2))
		got, err := l.JSONLines()
		require.NoError(t, err)
		want := []string{
			`{"state":{"wait":"open"}}`,
			`{"action":"Close","params":["r1",2],"state":{"wait":"<closed>"}}`,
		}
		assert.Equal(t, want, strings.Split(strings.TrimSuffix(string(got), "\n"), "\n"))
	})

	t.Run("SPECS-030 steps of many goroutines are logged in the order they ran", func(t *testing.T) {
		t.Parallel()
		const steps = 50
		var l Log
		count := 0
		g := tasks.New(t)
		for range steps {
			g.Go(func() {
				assert.NoError(t, l.Do("Add", func() (State, error) {
					count++
					return State{"n": count}, nil
				}))
			})
		}
		g.Wait()
		got, err := l.JSONLines()
		require.NoError(t, err)
		var want strings.Builder
		for i := range steps {
			fmt.Fprintf(&want, `{"action":"Add","state":{"n":%d}}`+"\n", i+1)
		}
		assert.Equal(t, want.String(), string(got))
	})

	t.Run("SPECS-030 a step that failed is not in the log", func(t *testing.T) {
		t.Parallel()
		var l Log
		refused := errors.New("refused")
		err := l.Do("Close", func() (State, error) { return State{"wait": "closed"}, refused })
		require.ErrorIs(t, err, refused)
		got, err := l.JSONLines()
		require.NoError(t, err)
		assert.Empty(t, got)
	})
}

// outcome takes the place of the test Conform reports to.
type outcome struct {
	testing.TB

	skipped, fatal, failed string
}

func (o *outcome) Helper()                        {}
func (o *outcome) Skipf(format string, a ...any)  { o.skipped = fmt.Sprintf(format, a...) }
func (o *outcome) Fatalf(format string, a ...any) { o.fatal = fmt.Sprintf(format, a...) }
func (o *outcome) Errorf(format string, a ...any) { o.failed = fmt.Sprintf(format, a...) }

func TestConformReportsTheChecker(t *testing.T) {
	var l Log
	l.See(State{"n": 1})
	conform := func(t *testing.T, l *Log) outcome {
		t.Helper()
		o := outcome{TB: t}
		Conform(&o, l, Model{Spec: "Some.tla"})
		return o
	}
	// checker is a program that ends with a status, in place of everystate.
	checker := func(t *testing.T, status int) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "checker")
		require.NoError(t, os.WriteFile(path, fmt.Appendf(nil, "#!/bin/sh\necho said \"$1\"\nexit %d\n", status), 0o700))
		return path
	}

	t.Run("SPECS-031 without the checker a test is skipped and says why", func(t *testing.T) {
		t.Setenv("EVERYSTATE", "no-such-checker")
		t.Setenv("CI", "")
		o := conform(t, &l)
		assert.Contains(t, o.skipped, "install everystate")
		assert.Empty(t, o.fatal+o.failed)
	})
	t.Run("SPECS-031 without the checker a test fails in CI", func(t *testing.T) {
		t.Setenv("EVERYSTATE", "no-such-checker")
		t.Setenv("CI", "true")
		o := conform(t, &l)
		assert.Contains(t, o.fatal, "no model checker in CI")
		assert.Empty(t, o.skipped)
	})
	t.Run("SPECS-031 a run the model allows passes", func(t *testing.T) {
		t.Setenv("EVERYSTATE", checker(t, 0))
		assert.Empty(t, conform(t, &l).failed)
	})
	t.Run("SPECS-031 a run the model refuses fails with the run", func(t *testing.T) {
		for _, status := range []int{exitInvariant, exitProperty, exitNoMatch} {
			t.Setenv("EVERYSTATE", checker(t, status))
			failed := conform(t, &l).failed
			assert.Contains(t, failed, ErrNotAllowed.Error())
			assert.Contains(t, failed, "said conform")
			assert.Contains(t, failed, `{"state":{"n":1}}`)
		}
	})
	t.Run("SPECS-031 a checker that gave no verdict fails", func(t *testing.T) {
		t.Setenv("EVERYSTATE", checker(t, 22))
		failed := conform(t, &l).failed
		assert.Contains(t, failed, "exit status 22")
		assert.NotContains(t, failed, ErrNotAllowed.Error())
	})
	t.Run("SPECS-031 an empty log fails", func(t *testing.T) {
		t.Setenv("EVERYSTATE", checker(t, 0))
		assert.Contains(t, conform(t, &Log{}).failed, "the log is empty")
	})
}
