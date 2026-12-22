package worker

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

type mockHeartbeatStore struct {
	mu         sync.Mutex
	batchCalls [][]string
}

func (m *mockHeartbeatStore) UpdateHeartbeat(context.Context, string) error {
	return nil
}

func (m *mockHeartbeatStore) BatchUpdateHeartbeat(_ context.Context, ids []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	clone := make([]string, len(ids))
	copy(clone, ids)
	m.batchCalls = append(m.batchCalls, clone)
	return nil
}

func (m *mockHeartbeatStore) calls() [][]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([][]string, len(m.batchCalls))
	for i := range m.batchCalls {
		out[i] = append([]string(nil), m.batchCalls[i]...)
	}
	return out
}

func TestHeartbeatManagerRegisterClaim(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-274 a heartbeat is sent for the claim the run was registered with", func(t *testing.T) {
		t.Parallel()
		h := NewHeartbeatSender(&mockHeartbeatStore{}, time.Hour)
		h.RegisterClaim("run-1", 3)
		h.RegisterClaim("run-2", 7)
		h.Register("run-3")

		_, claims := h.activeRuns()
		require.Equal(t, map[string]int64{"run-1": 3, "run-2": 7, "run-3": 0}, claims)
		require.Equal(t, 3, h.ActiveCount())

		h.Deregister("run-1", 3)
		_, claims = h.activeRuns()
		require.Equal(t, map[string]int64{"run-2": 7, "run-3": 0}, claims,
			"a finished attempt leaves no claim behind")
	})
}

func TestHeartbeatManager_RegisterDeregister_WRK070(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(h *HeartbeatManager)
		want int
	}{
		{
			name: "register increments active count",
			run: func(h *HeartbeatManager) {
				h.Register("run-1")
			},
			want: 1,
		},
		{
			name: "register duplicate keeps unique active count",
			run: func(h *HeartbeatManager) {
				h.Register("run-1")
				h.Register("run-1")
			},
			want: 1,
		},
		{
			name: "deregister removes run",
			run: func(h *HeartbeatManager) {
				h.Register("run-1")
				h.Deregister("run-1", 0)
			},
			want: 0,
		},
		{
			name: "duplicate deregister keeps active count at zero",
			run: func(h *HeartbeatManager) {
				h.Register("run-1")
				h.Register("run-1")
				h.Deregister("run-1", 0)
				h.Deregister("run-1", 0)
			},
			want: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := NewHeartbeatManager(&mockHeartbeatStore{}, 5*time.Millisecond)
			tt.run(h)
			require.Equal(t,
				tt.want,
				h.ActiveCount())
		})
	}
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestHeartbeatManager_Run_Batching(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	tests := []struct {
		name            string
		setup           func(h *HeartbeatManager)
		waitForCalls    int
		wantMinCalls    int
		wantFirstCallID map[string]struct{}
	}{
		{
			name: "issues batch update for active runs",
			setup: func(h *HeartbeatManager) {
				h.Register("run-1")
				h.Register("run-2")
			},
			waitForCalls: 1,
			wantMinCalls: 1,
			wantFirstCallID: map[string]struct{}{
				"run-1": {},
				"run-2": {},
			},
		},
		{
			name:         "skips empty batch",
			setup:        func(*HeartbeatManager) {},
			waitForCalls: 0,
			wantMinCalls: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			concWG := tasks.New(t)
			defer concWG.Wait()
			st := &mockHeartbeatStore{}
			h := NewHeartbeatManager(st, 5*time.Millisecond)
			tt.setup(h)

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			concWG.Go(func() {
				h.Run(ctx)
				close(done)
			})

			if tt.waitForCalls > 0 {
				waitForHeartbeatCalls(t, st, tt.waitForCalls, 300*time.Millisecond)
			} else {
				waitForNoHeartbeatCalls(t, st, 50*time.Millisecond)
			}

			cancel()
			select {
			case <-done:
			case <-time.After(300 * time.Millisecond):
				require.Fail(t, "Run() did not stop after cancel")
			}

			calls := st.calls()
			require.GreaterOrEqual(
				t, len(calls), tt.wantMinCalls,
			)

			if len(tt.wantFirstCallID) == 0 {
				require.Empty(t, calls)

				return
			}
			require.NotEmpty(t, calls)

			firstSet := make(map[string]struct{}, len(calls[0]))
			for _, id := range calls[0] {
				firstSet[id] = struct{}{}
			}
			require.Len(t, firstSet,

				len(tt.
					wantFirstCallID,
				))

			for id := range tt.wantFirstCallID {
				if _, ok := firstSet[id]; !ok {
					require.Failf(t, "test failure",

						"first batch ids = %v, missing %s", calls[0], id)
				}
			}
		})
	}
}

func TestHeartbeatManager_ConcurrentRegisterDeregister(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		workers    int
		iterations int
	}{
		{name: "low concurrency", workers: 8, iterations: 200},
		{name: "high concurrency", workers: 32, iterations: 200},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := NewHeartbeatManager(&mockHeartbeatStore{}, time.Hour)

			wg := tasks.New(t)
			for i := range tt.workers {
				id := fmt.Sprintf("run-%d", i)
				wg.Go(func() {
					for range tt.iterations {
						h.Register(id)
						h.Deregister(id, 0)
						h.Register(id)
					}
					h.Deregister(id, 0)
				})
			}

			wg.Wait()
			require.Equal(t, 0, h.ActiveCount())
		})
	}
}

func TestHeartbeatSender_Run(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()
	beats := make(chan struct{}, 10)
	st := &mockExecutorStore{}
	st.batchUpdateHeartbeatFn = func(_ context.Context, ids []string) error {
		require.False(t,
			len(ids) != 1 ||
				ids[0] !=
					"run-1",
		)

		beats <- struct{}{}
		return nil
	}

	hb := NewHeartbeatSender(st, 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		hb.Run(ctx, "run-1")
		close(done)
	})

	for i := range 2 {
		select {
		case <-beats:
		case <-time.After(300 * time.Millisecond):
			require.Failf(t, "test failure", "heartbeat %d not received in time", i+1)
		}
	}

	cancel()
	waitForSignal(t, done, "heartbeat sender did not stop after cancel")
}

func waitForHeartbeatCalls(t *testing.T, st *mockHeartbeatStore, want int, timeout time.Duration) {
	t.Helper()

	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(timeout)
	for {
		select {
		case <-ticker.C:
			if len(st.calls()) >= want {
				return
			}
		case <-deadline:
			require.Failf(t, "test failure", "timed out waiting for %d heartbeat calls", want)
		}
	}
}

func waitForNoHeartbeatCalls(t *testing.T, st *mockHeartbeatStore, wait time.Duration) {
	t.Helper()

	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(wait)
	for {
		select {
		case <-ticker.C:
			if len(st.calls()) > 0 {
				require.Fail(t,

					"expected no heartbeat calls, but got some")
			}
		case <-deadline:
			return
		}
	}
}

type cancelAwareHeartbeatStore struct {
	mockHeartbeatStore

	canceled []string
}

func (s *cancelAwareHeartbeatStore) ListCanceledRunIDs(_ context.Context, _ store.SystemScope, runIDs []string) ([]string, error) {
	return lo.Intersect(runIDs, s.canceled), nil
}

func TestHeartbeatManagerStopWhenCanceled(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-025 a beat that finds a run canceled stops it once", func(t *testing.T) {
		t.Parallel()
		h := NewHeartbeatSender(&cancelAwareHeartbeatStore{canceled: []string{"run-canceled"}}, time.Hour)
		stops := map[string]int{}
		for _, runID := range []string{"run-canceled", "run-kept"} {
			h.Register(runID)
			h.StopWhenCanceled(runID, 0, func() { stops[runID]++ })
		}

		h.flush(context.Background())
		h.flush(context.Background())

		require.Equal(t, map[string]int{"run-canceled": 1}, stops)
	})

	t.Run("a run that ended is no longer stopped", func(t *testing.T) {
		t.Parallel()
		h := NewHeartbeatSender(&cancelAwareHeartbeatStore{canceled: []string{"run-done"}}, time.Hour)
		h.Register("run-done")
		h.StopWhenCanceled("run-done", 0, func() { require.Fail(t, "stopped after the attempt ended") })
		h.Deregister("run-done", 0)
		h.Register("run-other")

		h.flush(context.Background())
	})
}

// claimRecorder keeps the claim each beat was sent with; 0 is a beat that counts
// for whoever holds the run.
type claimRecorder struct {
	mockHeartbeatStore

	claims []int64
}

func (s *claimRecorder) BatchUpdateHeartbeat(ctx context.Context, ids []string) error {
	for _, id := range ids {
		s.claims = append(s.claims, store.RunClaim(ctx, id))
	}
	return nil
}

// deadlineHook runs hook when the beat derives its timeout, which is after it
// has read the active runs.
type deadlineHook struct {
	context.Context //nolint:containedctx // it is a context, with one method replaced

	hook func()
}

func (c deadlineHook) Deadline() (time.Time, bool) {
	c.hook()
	return c.Context.Deadline()
}

func TestHeartbeatManagerBeatsCarryTheirClaim(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-393 a run that finishes while a beat is built keeps its claim on it", func(t *testing.T) {
		t.Parallel()
		sent := &claimRecorder{}
		h := NewHeartbeatSender(sent, time.Hour)
		h.RegisterClaim("run-1", 3)

		h.flush(deadlineHook{Context: t.Context(), hook: func() { h.Deregister("run-1", 3) }})

		require.Equal(t, []int64{3}, sent.claims)
	})

	t.Run("RUNS-393 no beat sees a claimed run before its claim", func(t *testing.T) {
		t.Parallel()
		sent := &claimRecorder{}
		h := NewHeartbeatSender(sent, time.Hour)
		wg := tasks.New(t)
		done := make(chan struct{})
		wg.Go(func() {
			defer close(done)
			for range 50_000 {
				h.RegisterClaim("run-1", 3)
				h.Deregister("run-1", 3)
			}
		})
		for running := true; running; {
			select {
			case <-done:
				running = false
			default:
				h.flush(t.Context())
			}
		}
		wg.Wait()

		require.NotContains(t, sent.claims, int64(0))
	})
}
