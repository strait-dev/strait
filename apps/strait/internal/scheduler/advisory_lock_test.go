package scheduler

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

type testAdvisoryLocker struct {
	acquired     bool
	tryCalls     int
	releaseCalls int
	releaseErr   error
}

func (l *testAdvisoryLocker) TryAdvisoryLock(context.Context, int64) (bool, error) {
	l.tryCalls++
	return l.acquired, nil
}

func (l *testAdvisoryLocker) ReleaseAdvisoryLock(context.Context, int64) error {
	l.releaseCalls++
	return l.releaseErr
}

type testAdvisoryRunner struct {
	testAdvisoryLocker

	acquired bool
	runCalls int
}

func (r *testAdvisoryRunner) RunWithAdvisoryLock(ctx context.Context, _ int64, fn func(context.Context) error) (bool, error) {
	r.runCalls++
	if !r.acquired {
		return false, nil
	}
	return true, fn(ctx)
}

func TestRunWithOptionalAdvisoryLock_PrefersPinnedRunner(t *testing.T) {
	t.Parallel()

	runner := &testAdvisoryRunner{acquired: true}
	ran := false
	acquired, err := runWithOptionalAdvisoryLock(t.Context(), runner, 123, func(context.Context) error {
		ran = true
		return nil
	})
	require.NoError(t,
		err)
	require.False(t, !acquired ||
		!ran)
	require.Equal(t, 1,
		runner.runCalls,
	)
	require.False(t, runner.
		tryCalls !=
		0 ||
		runner.
			releaseCalls != 0)
}

func TestRunWithOptionalAdvisoryLock_RunnerNotAcquiredSkipsWork(t *testing.T) {
	t.Parallel()

	runner := &testAdvisoryRunner{acquired: false}
	ran := false
	acquired, err := runWithOptionalAdvisoryLock(t.Context(), runner, 123, func(context.Context) error {
		ran = true
		return nil
	})
	require.NoError(t,
		err)
	require.False(t, acquired ||
		ran)
}

func TestRunWithOptionalAdvisoryLock_FallbackReleasesAfterWorkError(t *testing.T) {
	t.Parallel()

	workErr := errors.New("work failed")
	locker := &testAdvisoryLocker{acquired: true}
	acquired, err := runWithOptionalAdvisoryLock(t.Context(), locker, 123, func(context.Context) error {
		return workErr
	})
	require.True(t, acquired)
	require.ErrorIs(t, err, workErr)
	require.False(t, locker.
		tryCalls !=
		1 ||
		locker.
			releaseCalls != 1)
}

func TestRunWithOptionalAdvisoryLock_FallbackSurfacesReleaseError(t *testing.T) {
	t.Parallel()

	releaseErr := errors.New("release failed")
	locker := &testAdvisoryLocker{acquired: true, releaseErr: releaseErr}
	acquired, err := runWithOptionalAdvisoryLock(t.Context(), locker, 123, func(context.Context) error {
		return nil
	})
	require.True(t, acquired)
	require.ErrorIs(t, err, releaseErr)
}

func TestRunWithOptionalAdvisoryLock_FallbackReleasesAfterPanic(t *testing.T) {
	t.Parallel()

	locker := &testAdvisoryLocker{acquired: true}
	defer func() {
		require.NotNil(t,
			recover())
		require.False(t, locker.
			tryCalls !=
			1 ||
			locker.
				releaseCalls != 1)
	}()

	_, _ = runWithOptionalAdvisoryLock(t.Context(), locker, 123, func(context.Context) error {
		panic("locked section failed")
	})
}

// leaderScript answers each ask for the lock in turn, and then that another process holds it.
type leaderScript struct {
	testAdvisoryLocker

	start time.Time
	asked []time.Duration
	turns []func(context.Context, func(context.Context) error) (bool, error)
}

func (l *leaderScript) RunWithAdvisoryLock(ctx context.Context, _ int64, fn func(context.Context) error) (bool, error) {
	l.asked = append(l.asked, time.Since(l.start))
	if len(l.turns) == 0 {
		return false, nil
	}
	turn := l.turns[0]
	l.turns = l.turns[1:]
	return turn(ctx, fn)
}

func TestRunAsLeader(t *testing.T) {
	t.Parallel()
	t.Run("DUR-437 a process that does not lead asks every second, and leads again after a lost session", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			standby := func(context.Context, func(context.Context) error) (bool, error) { return false, nil }
			lose := func(ctx context.Context, fn func(context.Context) error) (bool, error) {
				held, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				return true, errors.Join(fn(held), store.ErrLockSessionLost)
			}
			hold := func(ctx context.Context, fn func(context.Context) error) (bool, error) { return true, fn(ctx) }
			locker := &leaderScript{start: time.Now(), turns: []func(context.Context, func(context.Context) error) (bool, error){standby, standby, lose, hold}}

			led := 0
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			RunAsLeader(ctx, locker, 123, "test", func(ctx context.Context) error {
				led++
				<-ctx.Done()
				return nil
			})

			assert.Equal(t, 2, led)
			assert.Equal(t, []time.Duration{0, time.Second, 2 * time.Second, 13 * time.Second}, locker.asked)
			assert.Equal(t, time.Minute, time.Since(locker.start), "it returns when its context ends")
		})
	})
}
