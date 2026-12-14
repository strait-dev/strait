package tasks

import (
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// recorder stands in for a test that fails.
type recorder struct {
	testing.TB

	mu       sync.Mutex
	failures []string
	cleanups []func()
}

func (*recorder) Helper() {}

func (r *recorder) Cleanup(f func()) { r.cleanups = append(r.cleanups, f) }

func (r *recorder) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *recorder) finish() {
	for _, cleanup := range slices.Backward(r.cleanups) {
		cleanup()
	}
}

func TestGroup(t *testing.T) {
	t.Parallel()

	t.Run("Wait waits for every task, also for one a task started", func(t *testing.T) {
		t.Parallel()
		var ran atomic.Int32
		g := New(t)
		for range 50 {
			g.Go(func() {
				g.Go(func() { ran.Add(1) })
				ran.Add(1)
			})
		}
		g.Wait()
		assert.EqualValues(t, 100, ran.Load())
	})

	t.Run("a group is usable again after a Wait", func(t *testing.T) {
		t.Parallel()
		var ran atomic.Int32
		g := New(t)
		g.Wait()
		for range 3 {
			g.Go(func() { ran.Add(1) })
			g.Wait()
		}
		assert.EqualValues(t, 3, ran.Load())
	})

	t.Run("Limit bounds the tasks that run together", func(t *testing.T) {
		t.Parallel()
		var running, most atomic.Int32
		g := Limit(t, 2)
		for range 20 {
			g.Go(func() {
				now := running.Add(1)
				for {
					old := most.Load()
					if now <= old || most.CompareAndSwap(old, now) {
						break
					}
				}
				runtime.Gosched()
				running.Add(-1)
			})
		}
		g.Wait()
		assert.LessOrEqual(t, most.Load(), int32(2))
	})

	t.Run("a panic fails the test at the Wait and names the line", func(t *testing.T) {
		t.Parallel()
		r := &recorder{TB: t}
		g := New(r)
		g.Go(func() { panic("boom") })
		g.Wait()
		r.finish()
		require.Len(t, r.failures, 1)
		assert.Contains(t, r.failures[0], "boom")
		assert.Contains(t, r.failures[0], "tasks_test.go")
	})

	t.Run("a panic nobody waited for fails the test at its end", func(t *testing.T) {
		t.Parallel()
		r := &recorder{TB: t}
		g := New(r)
		g.Go(func() { panic("boom") })
		_, _ = g.open[0].Wait()
		r.finish()
		require.Len(t, r.failures, 1)
		assert.Contains(t, r.failures[0], "boom")
	})

	t.Run("a task that runs on does not hold the end of the test", func(t *testing.T) {
		t.Parallel()
		r := &recorder{TB: t}
		g := New(r)
		release := make(chan struct{})
		g.Go(func() { <-release })
		r.finish()
		assert.Empty(t, r.failures)
		close(release)
	})

	t.Run("it works in a bubble of synctest", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			g := New(t)
			start := time.Now()
			g.Go(func() { time.Sleep(time.Hour) })
			g.Wait()
			assert.Equal(t, time.Hour, time.Since(start))
		})
	})
}
