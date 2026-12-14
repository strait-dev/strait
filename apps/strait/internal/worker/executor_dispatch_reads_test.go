//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A read before a dispatch that panics fails its run with the panic, whether it runs on the
// goroutine of the run or on one of its own, and the next run of the same executor is called.
func TestDISP170_APanicInAReadBeforeADispatchFailsThatRunOnly(t *testing.T) {
	t.Parallel()
	const broken = "run-broken"
	for name, tc := range map[string]struct {
		attempt int
		arm     func(*mockExecutorStore, func())
	}{
		"DISP-170 the circuit, next to the health score": {attempt: 1, arm: func(s *mockExecutorStore, panics func()) {
			s.canDispatchFn = func(context.Context, string, time.Time) (bool, *time.Time, error) {
				panics()
				return true, nil, nil
			}
		}},
		"DISP-170 the health score, on its own goroutine": {attempt: 1, arm: func(s *mockExecutorStore, panics func()) {
			s.getEndpointHealthScoreFn = func(context.Context, string) (*domain.EndpointHealthScore, error) {
				panics()
				return nil, nil
			}
		}},
		"DISP-170 the checkpoint, on its own goroutine": {attempt: 2, arm: func(s *mockExecutorStore, panics func()) {
			s.getLatestCheckpointFn = func(context.Context, string) (*domain.RunCheckpoint, error) {
				panics()
				return nil, nil
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
			defer server.Close()

			// The runs go one after the other, and only the reads of the first one panic.
			var armed atomic.Bool
			armed.Store(true)
			st := &mockExecutorStore{}
			st.getJobFn = func(context.Context, string) (*domain.Job, error) { return testJob(server.URL, 3, 5), nil }
			tc.arm(st, func() {
				if armed.Swap(false) {
					panic("the read broke")
				}
			})
			exec := newTestExecutor(t, st, &mockExecQueue{}, time.Hour, server.Client())

			run := testRun(tc.attempt)
			run.ID = broken
			run.Status = domain.RunStateRunning
			exec.submitClaimed(t.Context(), []domain.JobRun{*run}, time.Now())
			require.Eventually(t, func() bool { return !exec.pool.busy() }, 5*time.Second, time.Millisecond)

			calls := st.statusUpdates()
			require.Len(t, calls, 1)
			assert.Equal(t, broken, calls[0].id)
			assert.Contains(t, calls[0].fields["error"], "panic: ")
			assert.Contains(t, calls[0].fields["error"], "the read broke")
			assert.Zero(t, hits.Load(), "nothing is sent for the run that failed")

			next := testRun(tc.attempt)
			next.Status = domain.RunStateRunning
			exec.submitClaimed(t.Context(), []domain.JobRun{*next}, time.Now())
			require.NoError(t, exec.pool.Shutdown(t.Context()))
			assert.EqualValues(t, 1, hits.Load(), "the next run is called")
			assert.Zero(t, exec.pool.FailedTasks(), "the executor took the panic, not the pool")
		})
	}
}

// tick starts no task under a context that has ended. A read left out would look like one that
// found nothing: the run would be held at a circuit that is closed, or sent without its secrets.
func TestDISP171_EveryReadRunsUnderAnEndedContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	t.Run("DISP-171 the endpoint guards", func(t *testing.T) {
		t.Parallel()
		st := &mockExecutorStore{}
		st.canDispatchFn = func(ctx context.Context, _ string, _ time.Time) (bool, *time.Time, error) {
			return false, nil, ctx.Err()
		}
		st.getEndpointHealthScoreFn = func(ctx context.Context, _ string) (*domain.EndpointHealthScore, error) {
			return nil, ctx.Err()
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		got := exec.prefetchDispatchGuards(ctx, testJob("https://example.com/dispatch", 3, 30), executionPolicy{})
		require.ErrorIs(t, got.circuitErr, context.Canceled)
		require.ErrorIs(t, got.healthErr, context.Canceled)
	})
	t.Run("DISP-171 the inputs of the headers", func(t *testing.T) {
		t.Parallel()
		var checkpoints atomic.Int32
		st := &mockExecutorStore{}
		st.listSecretsFn = func(context.Context, string, string) ([]domain.JobSecret, error) {
			return nil, store.ErrProjectDeleted
		}
		st.getLatestCheckpointFn = func(context.Context, string) (*domain.RunCheckpoint, error) {
			checkpoints.Add(1)
			return nil, nil
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		_, err := exec.dispatchInputs(ctx, testJob("https://example.com/dispatch", 3, 30), testRun(2))
		require.Error(t, err, "a run is never sent without its secrets")
		assert.EqualValues(t, 1, checkpoints.Load())
	})
}

func TestReadTogether(t *testing.T) {
	t.Parallel()
	t.Run("no read is under way once it raises a panic", func(t *testing.T) {
		t.Parallel()
		for panics := range 3 {
			var started, ended atomic.Int32
			reads := make([]func(), 3)
			for i := range reads {
				reads[i] = func() {
					if i == panics {
						panic("boom")
					}
					started.Add(1)
					time.Sleep(20 * time.Millisecond)
					ended.Add(1)
				}
			}
			func() {
				defer func() {
					raised, ok := recover().(*tick.PanicError)
					if assert.True(t, ok) {
						assert.Equal(t, "boom", raised.Value)
					}
				}()
				readTogether(t.Context(), reads)
			}()
			assert.Equal(t, started.Load(), ended.Load())
		}
	})
	t.Run("a single read raises its own panic", func(t *testing.T) {
		t.Parallel()
		assert.PanicsWithValue(t, "boom", func() { readTogether(t.Context(), []func(){func() { panic("boom") }}) })
		assert.NotPanics(t, func() { readTogether(t.Context(), nil) })
	})
}
