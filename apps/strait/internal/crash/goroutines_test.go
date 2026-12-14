//go:build crash

package crash

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

func panicOf(f func()) (raised string) {
	defer func() {
		if v := recover(); v != nil {
			raised = fmt.Sprint(v)
		}
	}()
	f()
	return ""
}

// testBrokenHelpers proves that a helper that breaks fails its test. TestHarness runs it, and
// it needs no stack.
func testBrokenHelpers(t *testing.T) {
	t.Run("a panic stops no other goroutine and every wait raises it with its stack", func(t *testing.T) {
		t.Parallel()

		var g goroutines
		release := make(chan struct{})
		var ended atomic.Int64
		g.Go("proxy", func() { panic("broken proxy") })
		g.Go("copy", func() {
			<-release
			// One goroutine may start the next, as a listener does for each connection.
			g.Go("connection", func() { ended.Add(1) })
			ended.Add(1)
		})
		close(release)

		first := panicOf(g.Wait)
		second := panicOf(g.Wait)

		assert.EqualValues(t, 2, ended.Load())
		assert.Contains(t, first, "broken proxy")
		assert.Contains(t, first, "goroutines_test.go", "the stack names the line that panicked")
		assert.Equal(t, first, second)
	})

	t.Run("a wait without a goroutine returns and the group works after it", func(t *testing.T) {
		t.Parallel()

		var g goroutines
		g.Wait()
		var ran atomic.Bool
		g.Go("late", func() { ran.Store(true) })
		g.Wait()

		assert.True(t, ran.Load())
	})

	t.Run("stop reports a broken helper and goes on", func(t *testing.T) {
		t.Parallel()

		tb := &failingTB{}
		s := &Stack{tb: tb}
		var g goroutines
		g.Go("proxy", func() { panic("broken proxy") })
		after := false

		s.close("a helper", g.Wait)
		s.close("the next helper", func() { after = true })

		require.Len(t, tb.failures, 1)
		assert.Contains(t, tb.failures[0], "broken proxy")
		assert.True(t, after, "the steps after a broken one still run")
	})

	t.Run("a load raises the panic of a trigger at every stop", func(t *testing.T) {
		t.Parallel()

		s := &Stack{}
		var calls atomic.Int64
		load := s.startLoad(t.Context(), loadParams{rate: 1000, concurrency: 4, timeout: time.Minute, prefix: "run"},
			func(_ context.Context, key string) (string, error) {
				if calls.Add(1) == 3 {
					panic("broken trigger")
				}
				return key, nil
			})
		require.Eventually(t, func() bool { return calls.Load() >= 3 }, 10*time.Second, time.Millisecond)

		assert.Contains(t, panicOf(func() { load.Stop() }), "broken trigger")
		assert.Contains(t, panicOf(func() { load.Stop() }), "broken trigger", "a second stop says it again")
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
