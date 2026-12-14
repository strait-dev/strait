package worker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	orcstore "strait/internal/store"
	"strait/internal/workers"
)

// WRK-266: a call that reached no worker costs no attempt, and that rests on the move of its run to
// waiting. While the database does not answer the move is tried again, for a bounded time.
func TestExecuteWorkerMode_WRK266_UnsentCallRetriesTheMoveToWaiting(t *testing.T) {
	t.Parallel()
	away := fmt.Errorf("update run: %w", context.DeadlineExceeded)
	locked := orcstore.ErrRunLocked
	for name, tc := range map[string]struct {
		sent    error
		answers []error // of one try after the other; the last one repeats
		drain   time.Duration
		tries   int // 0: more than one
		within  [2]time.Duration
		moved   bool
	}{
		"WRK-266 an outage that ends in time":                  {answers: []error{away, away, away, nil}, tries: 4, within: [2]time.Duration{time.Second, 2 * time.Second}, moved: true},
		"WRK-266 workers that take other jobs":                 {sent: workers.ErrNoWorkerForJob, answers: []error{away, nil}, tries: 2, within: [2]time.Duration{0, time.Second}, moved: true},
		"WRK-266 the lock of a try that was cut":               {answers: []error{away, locked, nil}, tries: 3, within: [2]time.Duration{0, time.Second}, moved: true},
		"WRK-266 an outage that does not end":                  {answers: []error{away}, within: [2]time.Duration{9 * time.Second, 11 * time.Second}},
		"WRK-266 a claim that is lost is not tried again":      {answers: []error{orcstore.ErrRunConflict}, tries: 1},
		"WRK-266 a claim that is lost during the outage":       {answers: []error{away, orcstore.ErrRunConflict}, tries: 2, within: [2]time.Duration{0, time.Second}},
		"WRK-266 a refusal of the database is not tried again": {answers: []error{&pgconn.PgError{Code: "23514"}}, tries: 1},
		"WRK-266 a run another transaction holds":              {answers: []error{locked}, tries: 1},
		"WRK-266 a shutdown whose budget ends":                 {answers: []error{away}, drain: 3 * time.Second, within: [2]time.Duration{3 * time.Second, 4 * time.Second}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sent := tc.sent
			if sent == nil {
				sent = workers.ErrCallNotSent
			}
			ms := &mockExecutorStore{}
			exec, _ := newWorkerModeExecutor(t, ms, &fakeWorkerDispatcher{err: sent})
			synctest.Test(t, func(t *testing.T) {
				exec.drained = make(chan struct{}) // a channel of the bubble, so that its clock moves
				tries, moved := 0, false
				var lastWake time.Time
				ms.snoozeRunWithLockFn = func(ctx context.Context, _ string, _, to domain.RunStateName, fields map[string]any) error {
					assert.Equal(t, domain.RunStateWaiting, to)
					assert.NotContains(t, fields, "attempt")
					assert.Equal(t, 1, exec.heartbeat.ActiveCount(), "the run still has its heartbeat")
					_, bounded := ctx.Deadline()
					assert.True(t, bounded, "a try ends when the database says nothing")
					wake, ok := fields["next_retry_at"].(*time.Time)
					require.True(t, ok)
					assert.True(t, wake.After(time.Now()), "the run waits from the try that moves it")
					assert.True(t, wake.After(lastWake) || tries == 0)
					lastWake = *wake
					err := tc.answers[min(tries, len(tc.answers)-1)]
					tries++
					moved = err == nil
					return err
				}
				if tc.drain > 0 {
					time.AfterFunc(tc.drain, exec.endRetries)
				}
				run := testRun(1)
				run.Status = domain.RunStateRunning
				start := time.Now()
				exec.executeWorkerMode(t.Context(), run, workerModeJob(1))
				took := time.Since(start)

				assert.Equal(t, tc.moved, moved)
				if tc.tries > 0 {
					assert.Equal(t, tc.tries, tries)
				} else {
					assert.Greater(t, tries, 1)
				}
				assert.GreaterOrEqual(t, took, tc.within[0])
				assert.LessOrEqual(t, took, tc.within[1])
				assert.Zero(t, exec.heartbeat.ActiveCount())
				for _, update := range ms.statusUpdates() {
					assert.NotContains(t, []domain.RunStateName{domain.RunStateQueued, domain.RunStateFailed, domain.RunStateDeadLetter}, update.to)
				}
			})
		})
	}
}

// WRK-266: the budget of a shutdown ends the retries that are still under way.
func TestExecutorDrain_WRK266_EndsTheRetriesOfAnUnsentCall(t *testing.T) {
	t.Parallel()
	tried := make(chan struct{}, 100)
	ms := &mockExecutorStore{}
	ms.snoozeRunWithLockFn = func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
		tried <- struct{}{}
		return context.DeadlineExceeded
	}
	exec, _ := newWorkerModeExecutor(t, ms, &fakeWorkerDispatcher{err: workers.ErrCallNotSent})
	ended := make(chan struct{})
	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.pool.Submit(t.Context(), func() {
		defer close(ended)
		exec.executeWorkerMode(context.WithoutCancel(t.Context()), run, workerModeJob(1))
	})
	<-tried
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	poolErr, err := exec.Drain(ctx)
	require.ErrorIs(t, poolErr, context.DeadlineExceeded)
	require.True(t, err == nil || errors.Is(err, context.DeadlineExceeded), "%v", err)
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		require.Fail(t, "the retries go on after the budget of the shutdown")
	}
}

// WRK-266: the way back to the queue of a run that found no worker rests on one move too.
func TestExecuteWorkerMode_WRK266_NoWorkerRetriesTheMoveToQueued(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		answers []error // of one try after the other; the last one repeats
		tries   int
		queued  bool
	}{
		"WRK-266 an outage that ends in time":    {answers: []error{context.DeadlineExceeded, context.DeadlineExceeded, nil}, tries: 3, queued: true},
		"WRK-266 a claim that is lost meanwhile": {answers: []error{context.DeadlineExceeded, orcstore.ErrRunConflict}, tries: 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ms := &mockExecutorStore{}
			exec, _ := newWorkerModeExecutor(t, ms, &fakeWorkerDispatcher{err: workers.ErrNoWorkerForQueue})
			synctest.Test(t, func(t *testing.T) {
				exec.drained = make(chan struct{}) // a channel of the bubble, so that its clock moves
				tries, queued := 0, false
				ms.updateRunStatusFn = func(_ context.Context, _ string, _, to domain.RunStateName, fields map[string]any) error {
					assert.Equal(t, domain.RunStateQueued, to)
					assert.NotContains(t, fields, "attempt")
					err := tc.answers[min(tries, len(tc.answers)-1)]
					tries++
					queued = err == nil
					return err
				}
				run := testRun(1)
				run.Status = domain.RunStateRunning
				exec.executeWorkerMode(t.Context(), run, workerModeJob(1))
				assert.Equal(t, tc.tries, tries)
				assert.Equal(t, tc.queued, queued)
			})
		})
	}
}
