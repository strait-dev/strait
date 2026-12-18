package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

type mockIndexMaintenanceStore struct {
	mu    sync.Mutex
	calls []string
	errs  map[string]error
}

func (m *mockIndexMaintenanceStore) ReindexIndexConcurrently(_ context.Context, indexName string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, indexName)
	if err, ok := m.errs[indexName]; ok {
		return err
	}
	return nil
}

func (m *mockIndexMaintenanceStore) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.calls)
}

func TestIndexMaintainer_MissingIndexDoesNotAbortCycle(t *testing.T) {
	t.Parallel()

	s := &mockIndexMaintenanceStore{
		errs: map[string]error{
			"idx_runs_live": store.ErrIndexNotFound,
		},
	}
	maintainer := NewIndexMaintainer(s, time.Second)
	require.NoError(t,
		maintainer.
			runLocked(context.
				Background()))
	require.Equal(t, len(defaultReindexTargets), s.callCount())
}

func TestIndexMaintainer_ReindexErrorStillContinues(t *testing.T) {
	t.Parallel()

	s := &mockIndexMaintenanceStore{
		errs: map[string]error{
			"idx_runs_live": errors.New("reindex failed"),
		},
	}
	maintainer := NewIndexMaintainer(s, time.Second)
	require.NoError(t,
		maintainer.
			runLocked(context.
				Background()))
	require.Equal(t, len(defaultReindexTargets), s.callCount())
}

func TestIndexMaintainer_Run_RespectsInterval(t *testing.T) {
	t.Parallel()

	st := &mockIndexMaintenanceStore{}
	maintainer := NewIndexMaintainer(st, 20*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Millisecond)
	defer cancel()

	maintainer.Job().Run(ctx)
	require.GreaterOrEqual(t, st.
		callCount(), len(defaultReindexTargets))
}

func TestIndexMaintainer_DefaultInterval(t *testing.T) {
	t.Parallel()

	maintainer := NewIndexMaintainer(&mockIndexMaintenanceStore{}, 0)
	require.Equal(t, 24*time.Hour,

		maintainer.
			interval)
}

func TestIndexMaintainer_AdvisoryLock_Acquired(t *testing.T) {
	t.Parallel()

	var (
		mu           sync.Mutex
		tryCalls     int
		releaseCalls int
	)
	locker := &mockAdvisoryLocker{
		acquireFn: func(_ context.Context, _ int64) (bool, error) {
			mu.Lock()
			defer mu.Unlock()
			tryCalls++
			return true, nil
		},
		releaseFn: func(_ context.Context, _ int64) error {
			mu.Lock()
			defer mu.Unlock()
			releaseCalls++
			return nil
		},
	}

	st := &mockIndexMaintenanceStore{}
	maintainer := NewIndexMaintainer(st, 20*time.Millisecond).WithAdvisoryLocker(locker)

	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Millisecond)
	defer cancel()
	maintainer.Job().Run(ctx)
	require.GreaterOrEqual(t, st.
		callCount(), len(defaultReindexTargets))

	mu.Lock()
	finalTry := tryCalls
	finalRelease := releaseCalls
	mu.Unlock()
	require.NotEqual(t,
		0, finalTry,
	)
	require.Equal(t, finalTry,
		finalRelease,
	)
}

func TestIndexMaintainer_AdvisoryLock_NotAcquired(t *testing.T) {
	t.Parallel()

	var (
		mu           sync.Mutex
		releaseCalls int
	)
	locker := &mockAdvisoryLocker{
		acquireFn: func(_ context.Context, _ int64) (bool, error) {
			return false, nil
		},
		releaseFn: func(_ context.Context, _ int64) error {
			mu.Lock()
			defer mu.Unlock()
			releaseCalls++
			return nil
		},
	}

	st := &mockIndexMaintenanceStore{}
	maintainer := NewIndexMaintainer(st, 20*time.Millisecond).WithAdvisoryLocker(locker)

	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Millisecond)
	defer cancel()
	maintainer.Job().Run(ctx)
	require.Equal(t, 0,
		st.callCount(),
	)

	mu.Lock()
	finalRelease := releaseCalls
	mu.Unlock()
	require.Equal(t, 0,
		finalRelease,
	)
}

type mockAdvisoryLocker struct {
	acquireFn func(ctx context.Context, lockID int64) (bool, error)
	releaseFn func(ctx context.Context, lockID int64) error
}

func (m *mockAdvisoryLocker) TryAdvisoryLock(ctx context.Context, lockID int64) (bool, error) {
	if m.acquireFn != nil {
		return m.acquireFn(ctx, lockID)
	}
	return true, nil
}

func (m *mockAdvisoryLocker) ReleaseAdvisoryLock(ctx context.Context, lockID int64) error {
	if m.releaseFn != nil {
		return m.releaseFn(ctx, lockID)
	}
	return nil
}
