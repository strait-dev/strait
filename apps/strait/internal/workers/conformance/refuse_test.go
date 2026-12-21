package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// WRK-142: the reference worker waits what a quota refusal names, backs off with jitter after the refusals that
// leave the wait to it, and stops at the upgrade refusal. It proves the check that the SDK's worker is held to.
func TestWRK142ReferenceWorkerBacksOffAfterRefusals(t *testing.T) {
	t.Parallel()
	refuser, err := StartRefuser(t.Context(), ReconnectRefusals()...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, refuser.Stop(context.Background())) })

	worker := BackoffWorker(Backoff{Initial: 100 * time.Millisecond, Max: 5 * time.Second, Jitter: 0.25})
	err = worker(t.Context(), Session{
		Addr: refuser.Addr, APIKey: "key", WorkerID: "refused", Queue: "refused", JobSlug: "refused",
		ProtocolVersion: "1.0", HeartbeatEvery: time.Second,
	})
	require.Error(t, err, "the worker stops at the upgrade refusal")
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.NoError(t, CheckReconnects(refuser.Opened()))
}

// WRK-142: the check fails a worker that reconnects too early, in a tight loop, without jitter, or after it
// was told to upgrade.
func TestWRK142CheckFailsAWorkerWithoutBackoff(t *testing.T) {
	t.Parallel()
	at := func(gaps ...time.Duration) []time.Time {
		start := time.Unix(1_700_000_000, 0)
		out := make([]time.Time, 0, 1+len(gaps))
		out = append(out, start)
		for _, g := range gaps {
			start = start.Add(g)
			out = append(out, start)
		}
		return out
	}
	ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
	for name, opened := range map[string][]time.Time{
		"connects before retry_after_ms":   at(ms(300), ms(220), ms(410), ms(900), ms(1700)),
		"reconnects in a tight loop":       at(ms(700), ms(5), ms(6), ms(7), ms(8)),
		"doubles the wait without jitter":  at(ms(700), ms(200), ms(400), ms(800), ms(1600)),
		"keeps the same wait":              at(ms(700), ms(500), ms(500), ms(500), ms(500)),
		"connects again after the upgrade": at(ms(700), ms(220), ms(410), ms(900), ms(1700), ms(3000)),
		"stops before the upgrade refusal": at(ms(700), ms(220), ms(410)),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.ErrorIs(t, CheckReconnects(opened), errBackoff)
		})
	}
	assert.NoError(t, CheckReconnects(at(ms(700), ms(220), ms(410), ms(900), ms(1700))), "a worker with jittered backoff passes")
}
