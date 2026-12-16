package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

type fakePartitionStore struct {
	err      error
	panicRun bool
	calls    int
}

func (f *fakePartitionStore) EnsureOutboxHistoryPartitions(_ context.Context, _ int) error {
	f.calls++
	if f.panicRun {
		panic("partition store panic")
	}
	return f.err
}

func TestPartitionEnsurer_Defaults(t *testing.T) {
	t.Parallel()
	p := NewPartitionEnsurer(&fakePartitionStore{}, PartitionEnsurerConfig{})
	assert.Equal(t, 24*
		time.Hour,
		p.interval,
	)
	assert.Equal(t, 2,
		p.monthsAhead,
	)
}

func TestPartitionEnsurer_RunOnceHappyPath(t *testing.T) {
	t.Parallel()
	s := &fakePartitionStore{}
	p := NewPartitionEnsurer(s, PartitionEnsurerConfig{MonthsAhead: 3})
	require.NoError(t,
		p.runOnce(
			context.Background(),
		))
	assert.Equal(t, 1,
		s.calls)
	assert.EqualValues(t, 1,
		p.Iterations())
	assert.EqualValues(t, 0,
		p.Errors(),
	)
}

func TestPartitionEnsurer_StoreErrorAccumulates(t *testing.T) {
	t.Parallel()
	s := &fakePartitionStore{err: errors.New("create partition failed")}
	p := NewPartitionEnsurer(s, PartitionEnsurerConfig{})
	_ = p.runOnce(context.Background())
	_ = p.runOnce(context.Background())
	assert.EqualValues(t, 2,
		p.Errors(),
	)
}

func TestPartitionEnsurer_PanicReturnsError(t *testing.T) {
	t.Parallel()
	s := &fakePartitionStore{panicRun: true}
	p := NewPartitionEnsurer(s, PartitionEnsurerConfig{})
	require.Error(t, p.
		runOnce(context.
			Background()),
	)
	require.EqualValues(t, 1,
		p.Errors())
}

func TestPartitionEnsurer_RunOnceForTestPropagatesRecoveredPanic(t *testing.T) {
	t.Parallel()
	s := &fakePartitionStore{panicRun: true}
	p := NewPartitionEnsurer(s, PartitionEnsurerConfig{})
	require.Error(t, p.
		RunOnceForTest(context.
			Background()))
	require.EqualValues(t, 1,
		p.Iterations())
	require.EqualValues(t, 1,
		p.Errors())
}

func TestPartitionEnsurer_LockNotAcquired(t *testing.T) {
	t.Parallel()
	s := &fakePartitionStore{}
	locker := &fakeLocker{acquireOK: false}
	p := NewPartitionEnsurer(s, PartitionEnsurerConfig{}).WithAdvisoryLocker(locker)
	_ = p.runOnce(context.Background())
	assert.Equal(t, 0,
		s.calls)
}

func TestPartitionEnsurer_LockAcquiredAndReleased(t *testing.T) {
	t.Parallel()
	s := &fakePartitionStore{}
	locker := &fakeLocker{acquireOK: true}
	p := NewPartitionEnsurer(s, PartitionEnsurerConfig{}).WithAdvisoryLocker(locker)
	_ = p.runOnce(context.Background())
	assert.False(t, !locker.
		acquired ||
		!locker.
			released,
	)
}

func TestPartitionEnsurer_RunExitsOnCancel(t *testing.T) {
	t.Parallel()
	concWG := tasks.New(t)
	defer concWG.Wait()
	s := &fakePartitionStore{}
	p := NewPartitionEnsurer(s, PartitionEnsurerConfig{Interval: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		p.Job().Run(ctx)
		close(done)
	})
	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "did not exit on cancel")
	}
	assert.GreaterOrEqual(t, p.Iterations(),
		int64(2))
}

type fakeJournalPartitions struct {
	ensureErr, dropErr error
	from, endedBefore  time.Time
	days               int
	ensured, drops     int
}

func (f *fakeJournalPartitions) EnsureWorkflowJournalPartitions(_ context.Context, _ store.SystemScope, from time.Time, days int) error {
	f.ensured++
	f.from, f.days = from, days
	return f.ensureErr
}

func (f *fakeJournalPartitions) DropEmptyWorkflowJournalPartitions(_ context.Context, _ store.SystemScope, endedBefore time.Time) (int, error) {
	f.drops++
	f.endedBefore = endedBefore
	return 1, f.dropErr
}

func TestPartitionEnsurerKeepsJournalDays(t *testing.T) {
	t.Parallel()

	t.Run("WFL-246 a pass creates the journal days from yesterday through a week ahead and drops empty days past 45 days", func(t *testing.T) {
		t.Parallel()
		journal := &fakeJournalPartitions{}
		p := NewPartitionEnsurer(&fakePartitionStore{}, PartitionEnsurerConfig{}).WithWorkflowJournal(journal)
		before := time.Now()
		require.NoError(t, p.runOnce(context.Background()))
		assert.Equal(t, 1, journal.ensured)
		assert.Equal(t, journalDaysAhead+1, journal.days)
		assert.WithinDuration(t, before.AddDate(0, 0, -1), journal.from, time.Minute)
		assert.Equal(t, 1, journal.drops)
		assert.WithinDuration(t, before.Add(-journalDayKept), journal.endedBefore, time.Minute)
	})

	t.Run("WFL-246 a failed history pass still keeps the journal days and counts one error", func(t *testing.T) {
		t.Parallel()
		journal := &fakeJournalPartitions{}
		p := NewPartitionEnsurer(&fakePartitionStore{err: errors.New("history down")}, PartitionEnsurerConfig{}).
			WithWorkflowJournal(journal)
		require.Error(t, p.runOnce(context.Background()))
		assert.Equal(t, 1, journal.ensured)
		assert.EqualValues(t, 1, p.Errors())
	})

	t.Run("WFL-246 a failed create drops nothing and reports the error", func(t *testing.T) {
		t.Parallel()
		journal := &fakeJournalPartitions{ensureErr: errors.New("no room")}
		p := NewPartitionEnsurer(&fakePartitionStore{}, PartitionEnsurerConfig{}).WithWorkflowJournal(journal)
		require.ErrorIs(t, p.runOnce(context.Background()), journal.ensureErr)
		assert.Zero(t, journal.drops)
		assert.EqualValues(t, 1, p.Errors())
	})

	t.Run("WFL-246 a failed drop is reported", func(t *testing.T) {
		t.Parallel()
		journal := &fakeJournalPartitions{dropErr: errors.New("locked")}
		p := NewPartitionEnsurer(&fakePartitionStore{}, PartitionEnsurerConfig{}).WithWorkflowJournal(journal)
		require.ErrorIs(t, p.runOnce(context.Background()), journal.dropErr)
		assert.EqualValues(t, 1, p.Errors())
	})
}
