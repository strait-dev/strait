//go:build integration || crash

package stack

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failingTB stands in for a test that a helper fails.
type failingTB struct {
	testing.TB

	mu       sync.Mutex
	failures []string
}

func (*failingTB) Helper() {}

func (f *failingTB) Errorf(format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures = append(f.failures, fmt.Sprintf(format, args...))
}

// TestStackHelpers proves that a helper that breaks fails its test and that a
// process's log reader reports a line it cannot read. It needs no stack.
func TestStackHelpers(t *testing.T) {
	t.Parallel()

	t.Run("stop reports a broken helper and goes on", func(t *testing.T) {
		t.Parallel()

		tb := &failingTB{}
		s := &Stack{tb: tb}
		var g Goroutines
		g.Go("proxy", func() { panic("broken proxy") })
		after := false

		s.close("a helper", g.Wait)
		s.close("the next helper", func() { after = true })

		require.Len(t, tb.failures, 1)
		assert.Contains(t, tb.failures[0], "broken proxy")
		assert.True(t, after, "the steps after a broken one still run")
	})

	t.Run("a log line that is too long is reported", func(t *testing.T) {
		t.Parallel()

		p := &Process{spec: ProcessSpec{Name: "api"}}
		logs := strings.NewReader("first\n" + strings.Repeat("x", 2<<20) + "\nlast\n")

		err := p.scanLogs(logs, func() {})

		require.ErrorContains(t, err, "api")
		assert.Equal(t, []string{"first"}, p.logTail)
		assert.Zero(t, logs.Len(), "the pipe is emptied, because a full one stops the process")
	})
}
