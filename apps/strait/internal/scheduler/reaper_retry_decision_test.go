package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	storepkg "strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReaper_StaleRunWithAttemptsLeftIsNeverCrashedByAFailedRetryDecision pins
// DUR-089: a stale run with attempts left is requeued, and a transient error
// while the reaper decides or records the retry leaves the run for the next
// pass instead of ending it crashed.
func TestReaper_StaleRunWithAttemptsLeftIsNeverCrashedByAFailedRetryDecision(t *testing.T) {
	t.Parallel()

	errTransient := errors.New("connection reset by peer")

	cases := []struct {
		name  string
		store func(crashed *atomic.Int32) *mockReaperStore
	}{
		{
			name: "DUR-089 the job lookup fails",
			store: func(crashed *atomic.Int32) *mockReaperStore {
				return &mockReaperStore{
					getJobFn: func(context.Context, string) (*domain.Job, error) { return nil, errTransient },
				}
			},
		},
		{
			name: "DUR-089 scheduling the retry fails",
			store: func(crashed *atomic.Int32) *mockReaperStore {
				return &mockReaperStore{
					getJobFn: func(context.Context, string) (*domain.Job, error) {
						return &domain.Job{MaxAttempts: 10}, nil
					},
					scheduleRetryFn: func(context.Context, string, time.Time, int) error { return errTransient },
				}
			},
		},
		{
			name: "DUR-089 requeueing the run fails",
			store: func(crashed *atomic.Int32) *mockReaperStore {
				return &mockReaperStore{
					getJobFn: func(context.Context, string) (*domain.Job, error) {
						return &domain.Job{MaxAttempts: 10}, nil
					},
					scheduleRetryFn: func(context.Context, string, time.Time, int) error { return nil },
					updateRunStatusFn: func(_ context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
						if to == domain.RunStateQueued {
							return errTransient
						}
						crashed.Add(1)
						return nil
					},
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var crashed atomic.Int32
			store := tc.store(&crashed)
			store.listStaleRunsFn = func(context.Context, time.Duration) ([]domain.JobRun, error) {
				return []domain.JobRun{{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 1}}, nil
			}
			if store.updateRunStatusFn == nil {
				store.updateRunStatusFn = func(_ context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
					if to == domain.RunStateDeadLetter {
						crashed.Add(1)
					}
					return nil
				}
			}

			reaper := NewReaper(store, time.Second, time.Minute, 0, 0, false, nil)
			reaper.reapStale(context.Background())

			assert.Zero(t, crashed.Load(), "a stale run with attempts left was crashed after a failed retry decision")
		})
	}

	t.Run("DUR-089 the next pass requeues the run once the store recovers", func(t *testing.T) {
		t.Parallel()

		var passes, requeued, crashed atomic.Int32
		store := &mockReaperStore{
			listStaleRunsFn: func(context.Context, time.Duration) ([]domain.JobRun, error) {
				return []domain.JobRun{{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 1}}, nil
			},
			getJobFn: func(context.Context, string) (*domain.Job, error) {
				if passes.Add(1) == 1 {
					return nil, errTransient
				}
				return &domain.Job{MaxAttempts: 10}, nil
			},
			scheduleRetryFn: func(context.Context, string, time.Time, int) error { return nil },
			updateRunStatusFn: func(_ context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
				if to == domain.RunStateQueued {
					requeued.Add(1)
				}
				if to == domain.RunStateDeadLetter {
					crashed.Add(1)
				}
				return nil
			},
		}

		reaper := NewReaper(store, time.Second, time.Minute, 0, 0, false, nil)
		reaper.reapStale(context.Background())
		reaper.reapStale(context.Background())

		assert.EqualValues(t, 1, requeued.Load())
		assert.Zero(t, crashed.Load())
	})

	t.Run("DUR-089 a run the requeue cannot move is crashed, not left executing", func(t *testing.T) {
		t.Parallel()

		var crashed atomic.Int32
		store := &mockReaperStore{
			listStaleRunsFn: func(context.Context, time.Duration) ([]domain.JobRun, error) {
				return []domain.JobRun{{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 1}}, nil
			},
			getJobFn: func(context.Context, string) (*domain.Job, error) {
				return &domain.Job{MaxAttempts: 10}, nil
			},
			scheduleRetryFn: func(context.Context, string, time.Time, int) error { return nil },
			updateRunStatusFn: func(_ context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
				if to == domain.RunStateQueued {
					return fmt.Errorf("requeue: %w", storepkg.ErrRunConflict)
				}
				if to == domain.RunStateDeadLetter {
					crashed.Add(1)
				}
				return nil
			},
		}

		reaper := NewReaper(store, time.Second, time.Minute, 0, 0, false, nil)
		reaper.reapStale(context.Background())

		require.EqualValues(t, 1, crashed.Load())
	})

	t.Run("DUR-089 a run with no attempts left is still crashed", func(t *testing.T) {
		t.Parallel()

		var crashed atomic.Int32
		store := &mockReaperStore{
			listStaleRunsFn: func(context.Context, time.Duration) ([]domain.JobRun, error) {
				return []domain.JobRun{{ID: "run-1", JobID: "job-1", Status: domain.RunStateRunning, Attempt: 3}}, nil
			},
			getJobFn: func(context.Context, string) (*domain.Job, error) {
				return &domain.Job{MaxAttempts: 3}, nil
			},
			updateRunStatusFn: func(_ context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
				if to == domain.RunStateDeadLetter {
					crashed.Add(1)
				}
				return nil
			},
		}

		reaper := NewReaper(store, time.Second, time.Minute, 0, 0, false, nil)
		reaper.reapStale(context.Background())

		require.EqualValues(t, 1, crashed.Load())
	})
}
