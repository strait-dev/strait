package logdrain

import (
	"context"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"strait/internal/domain"
)

// panicOnceTransport panics on its first request and answers every later one.
type panicOnceTransport struct{ requests atomic.Int64 }

func (p *panicOnceTransport) RoundTrip(*http.Request) (*http.Response, error) {
	if p.requests.Add(1) == 1 {
		panic("transport panicked")
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
}

// siemLoopChild marks the child process of TestDUR395_ASIEMForwardPanic.
const siemLoopChild = "STRAIT_TEST_SIEM_LOOP_CHILD"

// A panic the loop does not recover ends the process, so the loop runs in a
// child process and its exit code is part of the proof.
func TestDUR395_ASIEMForwardPanic(t *testing.T) {
	t.Parallel()
	if os.Getenv(siemLoopChild) == "1" {
		transport := &panicOnceTransport{}
		drain := NewAuditSIEMDrain("https://siem.example.com", "tok", 1, time.Hour)
		drain.client = &http.Client{Transport: transport}
		drain.Start(t.Context())

		drain.Enqueue(context.Background(), domain.AuditEvent{ID: "ev-lost"})
		require.Eventually(t, func() bool { return drain.DrainedFailureCount() == 1 }, 5*time.Second, time.Millisecond)
		drain.Enqueue(context.Background(), domain.AuditEvent{ID: "ev-next"})
		require.Eventually(t, func() bool { return transport.requests.Load() == 2 }, 5*time.Second, time.Millisecond,
			"the loop forwards the event after the one that panicked")
		drain.Stop(t.Context())

		failures := drain.DrainedFailures()
		require.Len(t, failures, 1, "only the batch that panicked is in the sub-DLQ")
		assert.Equal(t, "ev-lost", failures[0].Event.ID)
		assert.Equal(t, "panic", failures[0].Reason)
		return
	}

	t.Run("DUR-395 a forward that panics once keeps its events in the sub-DLQ and ends neither the loop nor the process", func(t *testing.T) {
		t.Parallel()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDUR395_ASIEMForwardPanic$", "-test.v")
		cmd.Env = append(os.Environ(), siemLoopChild+"=1")
		out, err := cmd.CombinedOutput()
		lines := strings.Split(strings.TrimSpace(string(out)), "\n")
		require.NoError(t, err, strings.Join(lines[max(0, len(lines)-40):], "\n"))
	})
}

//nolint:paralleltest // looks for the goroutines of the whole process
func TestDUR395_AStoppedSIEMDrainLeavesNoGoroutine(t *testing.T) {
	// The events queued at the shutdown go through the same forward, and a panic
	// in one batch of them must not keep the flush lock or skip the rest.
	before := goleak.IgnoreCurrent()
	transport := &panicOnceTransport{}
	drain := NewAuditSIEMDrain("https://siem.example.com", "tok", 2, time.Hour)
	drain.client = &http.Client{Transport: transport}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	drain.ch = make(chan domain.AuditEvent, 8)
	for _, id := range []string{"ev-1", "ev-2", "ev-3"} {
		drain.ch <- domain.AuditEvent{ID: id}
	}
	drain.shutdownCh = make(chan struct{})
	// The loop itself must start, with the context that has ended handed to run.
	drain.openLoop(t.Context(), func(context.Context) { drain.run(ctx) })

	drain.Stop(t.Context())

	assert.Equal(t, int64(2), transport.requests.Load(), "the batch after the one that panicked is sent")
	assert.Equal(t, 2, drain.DrainedFailureCount())
	assert.True(t, drain.flushMu.TryLock(), "the flush lock is free")
	goleak.VerifyNone(t, before)
}
