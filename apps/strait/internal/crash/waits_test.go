//go:build crash

package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scheduleSpread returns n keys with due times spread evenly over
// [first, first+window).
func scheduleSpread(prefix string, n int, first time.Time, window time.Duration) map[string]time.Time {
	due := make(map[string]time.Time, n)
	for i := range n {
		due[fmt.Sprintf("%s-%06d", prefix, i)] = first.Add(window * time.Duration(i) / time.Duration(n))
	}
	return due
}

// lateness returns how late each woken timer fired, and the timers that never
// woke.
func lateness(wakes []TimerWake) (late []time.Duration, unwoken []string) {
	for _, w := range wakes {
		if w.WokeAt.IsZero() {
			unwoken = append(unwoken, w.RunID)
			continue
		}
		late = append(late, w.Late())
	}
	return late, unwoken
}

// samplePercentile returns the p-th percentile of samples after asserting
// there are want of them, so a percentile over only the events that happened
// cannot pass while the others never did.
func samplePercentile(t *testing.T, samples []time.Duration, want int, p float64, what string) time.Duration {
	t.Helper()
	assert.Len(t, samples, want, "%s: samples", what)
	return Percentile(samples, p)
}

// firedMoreThanOnce lists timers with more than one promotion or more than one
// delayed_due ready event.
func firedMoreThanOnce(wakes []TimerWake) []string {
	var out []string
	for _, w := range wakes {
		if w.Wakes > 1 || w.ReadyEvents > 1 {
			out = append(out, fmt.Sprintf("%s wakes=%d ready_events=%d", w.RunID, w.Wakes, w.ReadyEvents))
		}
	}
	return out
}

// waitUntil sleeps until t or until ctx ends.
func waitUntil(ctx context.Context, t time.Time) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(t)):
		return nil
	}
}

// TestTimersFireOnceWithTwoEngineProcesses schedules many delayed runs on a
// stack with two worker processes. Every worker runs the delayed poller (it
// has no leader), so the two promote the same due rows at the same time.
// The endpoint does not dedupe, so a timer that fired twice would show as a
// second call and a second effect.
func TestTimersFireOnceWithTwoEngineProcesses(t *testing.T) {
	const timers = 2000
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	s := Start(t, Config{})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "timers-once"})
	require.NoError(t, err)

	first := time.Now().Add(90 * time.Second)
	window := 20 * time.Second
	scheduleStart := time.Now()
	accepted, err := s.ScheduleRuns(ctx, jobID, scheduleSpread("once", timers, first, window))
	require.NoError(t, err)
	t.Logf("scheduled %d timers in %s", len(accepted), time.Since(scheduleStart).Round(time.Millisecond))
	require.Less(t, time.Now(), first, "scheduling took longer than the lead time")

	require.NoError(t, waitUntil(ctx, first.Add(window)))
	rep, err := s.WaitFinished(ctx, accepted, 2*time.Minute)
	require.NoError(t, err)
	wakes, err := s.TimerWakes(ctx)
	require.NoError(t, err)
	late, unwoken := lateness(wakes)
	t.Logf("runs: %s", rep)
	t.Logf("timers=%d woke=%d late p50=%s p99=%s max=%s", len(wakes), len(late),
		Percentile(late, 50).Round(time.Millisecond), Percentile(late, 99).Round(time.Millisecond), Percentile(late, 100).Round(time.Millisecond))

	t.Run("DUR-088 each timer fires once with two engine processes", func(t *testing.T) {
		require.Len(t, wakes, timers)
		assert.Empty(t, unwoken, "timers that never woke")
		assert.Empty(t, firedMoreThanOnce(wakes), "timers promoted more than once")
		assert.Empty(t, rep.RepeatedCallKeys, "runs dispatched again after a successful call: %s", rep)
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestTimerDueDuringFailover kills the worker processes while their timers
// come due. Today's engine has no timer leader: every worker runs the delayed
// poller, so "the holder" is every live worker. The test kills both workers
// at the first due time and keeps them down for downtime, then runs a random
// kill loop over them through the rest of the due window. Timers due while
// no worker runs fire after the restart.
func TestTimerDueDuringFailover(t *testing.T) {
	const (
		timers   = 1000
		downtime = 5 * time.Second
		kills    = 10
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "timers-failover"})
	require.NoError(t, err)
	workers := []*Process{s.Process("worker-1"), s.Process("worker-2")}

	first := time.Now().Add(20 * time.Second)
	window := 30 * time.Second
	accepted, err := s.ScheduleRuns(ctx, jobID, scheduleSpread("failover", timers, first, window))
	require.NoError(t, err)
	require.Less(t, time.Now(), first, "scheduling took longer than the lead time")

	require.NoError(t, waitUntil(ctx, first))
	for _, w := range workers {
		require.NoError(t, w.Kill())
	}
	time.Sleep(downtime)
	for _, w := range workers {
		require.NoError(t, w.Start(ctx))
	}
	stats, err := RunKills(ctx, KillPlan{Kills: kills, Targets: workers, MinGap: 500 * time.Millisecond, MaxGap: 2 * time.Second})
	require.NoError(t, err, stats.String())
	require.NoError(t, waitUntil(ctx, first.Add(window)))

	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	wakes, err := s.TimerWakes(ctx)
	require.NoError(t, err)
	late, unwoken := lateness(wakes)
	maxLate := Percentile(late, 100)
	t.Logf("kill loop: %s", stats)
	t.Logf("runs: %s", rep)
	t.Logf("timers=%d woke=%d late p50=%s p99=%s max=%s (both workers down %s at the first due time)", len(wakes), len(late),
		Percentile(late, 50).Round(time.Millisecond), Percentile(late, 99).Round(time.Millisecond), maxLate.Round(time.Millisecond), downtime)

	t.Run("DUR-089 timers due during failover fire once after takeover within the failover bound", func(t *testing.T) {
		require.Len(t, wakes, timers)
		assert.Empty(t, unwoken, "timers that never woke")
		assert.Empty(t, firedMoreThanOnce(wakes), "timers promoted more than once")
		assert.Less(t, samplePercentile(t, late, timers, 100, "timer wake"), failoverBound, "latest timer wake")
		assert.Greater(t, maxLate, downtime, "no timer came due while both workers were down")
		assert.Empty(t, rep.Problems(), rep.String())
	})
}
