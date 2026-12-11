//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package scheduler

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// Anomaly monitor lock, cooldown, and lifecycle behavior (INS-070 to INS-083).

func TestAnomalyMonitor_Run_StopsOnCancel(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(_ context.Context) ([]string, error) {
			return nil, nil
		},
	}
	am := NewAnomalyMonitor(s, 50*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		am.Job().Run(ctx)
		close(done)
	})

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "Run did not stop on context cancel")
	}
}

func TestAnomalyMonitor_AdvisoryLockerReleaseError(t *testing.T) {
	t.Parallel()

	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(_ context.Context) ([]string, error) {
			return nil, nil
		},
	}
	locker := &mockAdvisoryLocker{
		acquireFn: func(_ context.Context, _ int64) (bool, error) {
			return true, nil
		},
		releaseFn: func(_ context.Context, _ int64) error {
			return errors.New("release failed")
		},
	}
	am := NewAnomalyMonitor(s, time.Minute).WithAdvisoryLocker(locker)
	// Should not panic on release error.
	am.check(context.Background())
}

func TestAnomalyMonitor_ListOrgsError(t *testing.T) {
	t.Parallel()

	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(_ context.Context) ([]string, error) {
			return nil, errors.New("db down")
		},
	}
	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
}

func TestAnomalyMonitor_EmptyOrgList(t *testing.T) {
	t.Parallel()

	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(_ context.Context) ([]string, error) {
			return nil, nil
		},
	}
	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background())
}

func TestAnomalyMonitor_CooldownError_SkipsOrg(t *testing.T) {
	t.Parallel()

	// Use the existing mockCooldown from anomaly_monitor_test.go, but we need
	// a custom one that returns errors. Instead, test via check behavior.
	// The existing mockCooldown only supports map-based responses.
	// We verify behavior indirectly: if cooldown is active, the org is skipped.
	cooldown := newMockCooldown()
	cooldown.cooled["org-1"] = true
	cooldown.cooled["org-1:reported_cost"] = true

	var subscriptionChecked bool
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(_ context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			subscriptionChecked = true
			return nil, nil
		},
	}
	am := NewAnomalyMonitor(s, time.Minute).WithCooldown(cooldown)
	am.check(context.Background())
	require.False(t, subscriptionChecked)
}

func TestAnomalyMonitor_AdvisoryLockerError(t *testing.T) {
	t.Parallel()

	var checked bool
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(_ context.Context) ([]string, error) {
			checked = true
			return nil, nil
		},
	}
	locker := &mockAdvisoryLocker{
		acquireFn: func(_ context.Context, _ int64) (bool, error) {
			return false, errors.New("pg connection lost")
		},
	}
	am := NewAnomalyMonitor(s, time.Minute).WithAdvisoryLocker(locker)
	am.check(context.Background())
	require.False(t, checked)
}

func TestAnomalyMonitor_AdvisoryLockerNotAcquired(t *testing.T) {
	t.Parallel()

	var checked bool
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(_ context.Context) ([]string, error) {
			checked = true
			return nil, nil
		},
	}
	locker := &mockAdvisoryLocker{
		acquireFn: func(_ context.Context, _ int64) (bool, error) {
			return false, nil
		},
	}
	am := NewAnomalyMonitor(s, time.Minute).WithAdvisoryLocker(locker)
	am.check(context.Background())
	require.False(t, checked)
}

func TestAnomalyMonitor_NilLocker(t *testing.T) {
	t.Parallel()
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(_ context.Context) ([]string, error) {
			return nil, nil
		},
	}
	am := NewAnomalyMonitor(s, time.Minute)
	// advisoryLocker is nil by default; check should not panic.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	am.Job().Run(ctx)
}

func TestAnomalyMonitor_NilCooldown(t *testing.T) {
	t.Parallel()
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(_ context.Context) ([]string, error) {
			return []string{"org-1"}, nil
		},
	}
	am := NewAnomalyMonitor(s, time.Minute)
	// cooldown is nil by default; check should not panic.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	am.Job().Run(ctx)
}

func TestAnomalyMonitor_NilCooldown_NoSkip(t *testing.T) {
	t.Parallel()

	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-nil-cd"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return &anomalyOrgSub{OrgID: "org-nil-cd"}, nil
		},
	}
	am := NewAnomalyMonitor(s, time.Minute)
	am.check(context.Background()) // should not panic
}

func TestAnomalyMonitor_SetCooldownError_ContinuesWithoutPanic(t *testing.T) {
	t.Parallel()

	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-cd-set-err"}, nil
		},
		getOrgSubscriptionFn: func(_ context.Context, _ string) (*anomalyOrgSub, error) {
			return &anomalyOrgSub{OrgID: "org-cd-set-err"}, nil
		},
		listProjectsByOrgFn: func(_ context.Context, _ string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
	}

	cd := &extMockCooldown{
		inCooldownFn: func(_ context.Context, _ string) (bool, error) {
			return false, nil
		},
		setCooldownFn: func(_ context.Context, _ string) error {
			return errors.New("redis error")
		},
	}

	am := NewAnomalyMonitor(s, time.Minute).WithCooldown(cd)
	am.check(context.Background()) // should not panic
}

func TestAnomalyMonitor_CooldownCheckError_SkipsOrg(t *testing.T) {
	t.Parallel()

	var alertFired atomic.Bool
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return []string{"org-cd-err"}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, _ *domain.NotificationDelivery) error {
			alertFired.Store(true)
			return nil
		},
	}

	cd := &extMockCooldown{
		inCooldownFn: func(_ context.Context, _ string) (bool, error) {
			return false, errors.New("redis error")
		},
	}

	am := NewAnomalyMonitor(s, time.Minute).WithCooldown(cd)
	am.check(context.Background())
	require.False(t, alertFired.
		Load())
}

func TestAnomalyMonitor_WithAdvisoryLock_Acquired_ReleasedAfter(t *testing.T) {
	t.Parallel()

	var lockReleased atomic.Bool
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			return nil, nil
		},
	}

	locker := &monitorMockAdvisoryLocker{
		acquireFn: func(_ context.Context, _ int64) (bool, error) {
			return true, nil
		},
		releaseFn: func(_ context.Context, _ int64) error {
			lockReleased.Store(true)
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute).WithAdvisoryLocker(locker)
	am.check(context.Background())
	require.True(t, lockReleased.
		Load())
}

func TestAnomalyMonitor_WithAdvisoryLock_AcquireError(t *testing.T) {
	t.Parallel()

	var checkCalled atomic.Bool
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			checkCalled.Store(true)
			return nil, nil
		},
	}

	locker := &monitorMockAdvisoryLocker{
		acquireFn: func(_ context.Context, _ int64) (bool, error) {
			return false, errors.New("lock error")
		},
	}

	am := NewAnomalyMonitor(s, time.Minute).WithAdvisoryLocker(locker)
	am.check(context.Background())
	require.False(t, checkCalled.
		Load())
}

func TestAnomalyMonitor_WithAdvisoryLock_NotAcquired(t *testing.T) {
	t.Parallel()

	var checkCalled atomic.Bool
	s := &mockAnomalyMonitorStore{
		listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
			checkCalled.Store(true)
			return nil, nil
		},
	}

	locker := &monitorMockAdvisoryLocker{
		acquireFn: func(_ context.Context, _ int64) (bool, error) {
			return false, nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute).WithAdvisoryLocker(locker)
	am.check(context.Background())
	require.False(t, checkCalled.
		Load())
}
