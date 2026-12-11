package scheduler

import (
	"cmp"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var _ PartitionReclaimerStore = (*fakeReclaimerStore)(nil)

type fakeReclaimerStore struct {
	outboxPartitions []string
	rowCounts        map[string]int64
	estimatedCounts  map[string]int64
	dropped          []string
	ddlErr           error
	atomicDropCalled map[string]bool
	dbNow            time.Time
	dbErr            error
}

func (f *fakeReclaimerStore) ListOutboxHistoryPartitions(_ context.Context) ([]string, error) {
	return f.outboxPartitions, nil
}

func (f *fakeReclaimerStore) PartitionEstimatedRowCount(_ context.Context, name string) (int64, error) {
	if f.estimatedCounts != nil {
		if est, ok := f.estimatedCounts[name]; ok {
			return est, nil
		}
	}
	return 0, nil
}

func (f *fakeReclaimerStore) DropPartitionIfEmptyWithTimeout(_ context.Context, partition string, _ time.Duration) (bool, error) {
	if f.atomicDropCalled == nil {
		f.atomicDropCalled = make(map[string]bool)
	}
	f.atomicDropCalled[partition] = true
	if f.ddlErr != nil {
		return false, f.ddlErr
	}
	if f.rowCounts[partition] > 0 {
		return false, nil
	}
	f.dropped = append(f.dropped, partition)
	return true, nil
}

func TestPartitionReclaimer_SkipsRecentPartitions(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	currentMonth := now.Format("2006_01")
	prevMonth := now.AddDate(0, -1, 0).Format("2006_01")

	s := &fakeReclaimerStore{
		outboxPartitions: []string{
			"enqueue_outbox_history_p" + currentMonth,
			"enqueue_outbox_history_p" + prevMonth,
		},
		rowCounts: map[string]int64{},
	}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 2})
	require.NoError(t,
		r.RunOnceForTest(context.
			Background()))
	assert.Empty(t, s.dropped)
}

func TestPartitionReclaimer_DropsEmptyOldPartition(t *testing.T) {
	t.Parallel()
	old := time.Now().UTC().AddDate(0, -6, 0).Format("2006_01")

	s := &fakeReclaimerStore{
		outboxPartitions: []string{"enqueue_outbox_history_p" + old},
		rowCounts:        map[string]int64{"enqueue_outbox_history_p" + old: 0},
	}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 2})
	require.NoError(t,
		r.RunOnceForTest(context.
			Background()))
	require.Len(t, s.dropped,

		1)
}

func TestPartitionReclaimer_SkipsNonEmptyPartition(t *testing.T) {
	t.Parallel()
	old := time.Now().UTC().AddDate(0, -6, 0).Format("2006_01")

	s := &fakeReclaimerStore{
		outboxPartitions: []string{"enqueue_outbox_history_p" + old},
		rowCounts:        map[string]int64{"enqueue_outbox_history_p" + old: 42},
	}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 2})
	require.NoError(t,
		r.RunOnceForTest(context.
			Background()))
	assert.Empty(t, s.dropped)
}

func TestPartitionReclaimer_DropsOutboxHistoryPartition(t *testing.T) {
	t.Parallel()
	old := time.Now().UTC().AddDate(0, -6, 0).Format("2006_01")

	s := &fakeReclaimerStore{
		outboxPartitions: []string{"enqueue_outbox_history_p" + old},
		rowCounts:        map[string]int64{"enqueue_outbox_history_p" + old: 0},
	}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 2})
	require.NoError(t,
		r.RunOnceForTest(context.
			Background()))
	require.Len(t, s.dropped,

		1)
}

func TestPartitionReclaimer_InvalidPartitionName(t *testing.T) {
	t.Parallel()
	s := &fakeReclaimerStore{
		outboxPartitions: []string{
			"not_a_valid_partition",
			"enqueue_outbox_history_p_nope",
			"enqueue_outbox_history_pNOT_MONTH",
			"; DROP TABLE runs;--",
		},
		rowCounts: map[string]int64{},
	}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 0})
	require.NoError(t,
		r.RunOnceForTest(context.
			Background()))
	assert.Empty(t, s.dropped)
}

func TestPartitionReclaimer_DDLError(t *testing.T) {
	t.Parallel()
	old := time.Now().UTC().AddDate(0, -6, 0).Format("2006_01")
	ddlErr := errors.New("lock timeout")

	s := &fakeReclaimerStore{
		outboxPartitions: []string{"enqueue_outbox_history_p" + old},
		rowCounts:        map[string]int64{"enqueue_outbox_history_p" + old: 0},
		ddlErr:           ddlErr,
	}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 2})
	require.NoError(t,
		r.RunOnceForTest(context.
			Background()))
	assert.EqualValues(t, 1,
		r.Errors())
	assert.EqualValues(t, 0,
		r.Dropped())
}

func TestPartitionReclaimer_IterationsIncrement(t *testing.T) {
	t.Parallel()
	s := &fakeReclaimerStore{rowCounts: map[string]int64{}}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{})
	for range 3 {
		_ = r.RunOnceForTest(context.Background())
	}
	assert.EqualValues(t, 3,
		r.Iterations())
}

func TestPartitionReclaimer_Defaults(t *testing.T) {
	t.Parallel()
	r := NewPartitionReclaimer(&fakeReclaimerStore{rowCounts: map[string]int64{}}, PartitionReclaimerConfig{})
	assert.Equal(t, 24*
		time.
			Hour, r.interval,
	)
	assert.Equal(t, 2,
		r.safetyMonths,
	)
}

func TestPartitionReclaimer_SkipsOnEstimateNonEmpty(t *testing.T) {
	t.Parallel()
	old := time.Now().UTC().AddDate(0, -6, 0).Format("2006_01")
	name := "enqueue_outbox_history_p" + old

	s := &fakeReclaimerStore{
		outboxPartitions: []string{name},
		rowCounts:        map[string]int64{name: 0},
		estimatedCounts:  map[string]int64{name: 500},
	}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 2})
	require.NoError(t,
		r.RunOnceForTest(context.
			Background()))
	assert.False(t, s.atomicDropCalled[name])
	assert.Empty(t, s.dropped)
}

func TestPartitionReclaimer_FallsThroughOnEstimateZero(t *testing.T) {
	t.Parallel()
	old := time.Now().UTC().AddDate(0, -6, 0).Format("2006_01")
	name := "enqueue_outbox_history_p" + old

	s := &fakeReclaimerStore{
		outboxPartitions: []string{name},
		rowCounts:        map[string]int64{name: 0},
		estimatedCounts:  map[string]int64{name: 0},
	}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 2})
	require.NoError(t,
		r.RunOnceForTest(context.
			Background()))
	assert.True(t, s.atomicDropCalled[name])
	assert.Len(t, s.dropped,
		1,
	)
}

func TestPartitionReclaimer_UsesAtomicDropAfterEstimateZero(t *testing.T) {
	t.Parallel()
	old := time.Now().UTC().AddDate(0, -6, 0).Format("2006_01")
	name := "enqueue_outbox_history_p" + old

	s := &fakeReclaimerStore{
		outboxPartitions: []string{name},
		rowCounts:        map[string]int64{name: 17},
		estimatedCounts:  map[string]int64{name: 0},
	}
	r := NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 2})
	require.NoError(t,
		r.RunOnceForTest(context.
			Background()))
	require.True(t, s.atomicDropCalled[name])
	require.Empty(t, s.dropped)
}

// DatabaseTime answers with dbNow, or with the test process's clock.
func (f *fakeReclaimerStore) DatabaseTime(context.Context) (time.Time, error) {
	if f.dbErr != nil {
		return time.Time{}, f.dbErr
	}
	return cmp.Or(f.dbNow, time.Now()), nil
}

func TestPartitionReclaimer_AgesOnTheDatabaseClock(t *testing.T) {
	t.Parallel()
	t.Run("DUR-091 which month is old enough follows the database clock", func(t *testing.T) {
		t.Parallel()
		s := &fakeReclaimerStore{
			outboxPartitions: []string{"enqueue_outbox_history_p2020_01", "enqueue_outbox_history_p2020_02"},
			rowCounts:        map[string]int64{},
			dbNow:            time.Date(2020, 3, 31, 23, 0, 0, 0, time.UTC),
		}

		require.NoError(t, NewPartitionReclaimer(s, PartitionReclaimerConfig{SafetyMonths: 2}).RunOnceForTest(t.Context()))

		assert.Empty(t, s.dropped, "a partition inside the safety months")
	})
}
