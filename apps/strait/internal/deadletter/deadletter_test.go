package deadletter_test

import (
	"context"
	"errors"
	"testing"

	"strait/internal/deadletter"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeStore counts one job's and one project's dead letters.
type fakeStore struct {
	job     int
	project int
	counts  int
	masked  int

	countErr error
	maskErr  error
}

func (f *fakeStore) DLQDepth(context.Context, string, string) (int, error) {
	f.counts++
	return f.job, f.countErr
}

func (f *fakeStore) DLQDepthByProject(context.Context, string) (int, error) {
	f.counts++
	return f.project, f.countErr
}

func (f *fakeStore) MaskOldestDLQRow(context.Context, string, string) (string, error) {
	if f.maskErr != nil {
		return "", f.maskErr
	}
	f.masked++
	return "oldest", nil
}

func (f *fakeStore) DLQDepths(context.Context, []domain.DLQScope) (domain.DLQCounts, error) {
	return domain.DLQCounts{}, f.countErr
}

func (f *fakeStore) MaskDLQOverflow(context.Context, map[domain.DLQScope]int) (int64, error) {
	return 0, f.maskErr
}

var run = deadletter.Run{ProjectID: "p", JobID: "j", RunID: "r"}

func TestCapTarget(t *testing.T) {
	t.Parallel()

	perJob := deadletter.Limits{MaxPerJob: 2}
	reject := deadletter.Limits{MaxPerJob: 2, MaxPerProject: 5, Policy: deadletter.Reject}
	const overflowed = "dlq overflow: cap reached before dead-lettering run: boom"

	tests := []struct {
		name       string
		limits     deadletter.Limits
		store      fakeStore
		wantState  domain.RunStateName
		wantError  string
		wantMasked int
	}{
		{
			name:      "RUNS-142 a run under the caps is dead-lettered",
			limits:    reject,
			store:     fakeStore{job: 1, project: 4},
			wantState: domain.RunStateDeadLetter,
			wantError: "boom",
		},
		{
			name:       "RUNS-142 drop_oldest hides the oldest dead letter",
			limits:     deadletter.Limits{MaxPerJob: 2, Policy: deadletter.DropOldest},
			store:      fakeStore{job: 2},
			wantState:  domain.RunStateDeadLetter,
			wantError:  "boom",
			wantMasked: 1,
		},
		{
			name:       "RUNS-142 no policy is drop_oldest",
			limits:     perJob,
			store:      fakeStore{job: 2},
			wantState:  domain.RunStateDeadLetter,
			wantError:  "boom",
			wantMasked: 1,
		},
		{
			name:       "RUNS-142 an unknown policy is drop_oldest",
			limits:     deadletter.Limits{MaxPerJob: 2, Policy: "nonsense"},
			store:      fakeStore{job: 2},
			wantState:  domain.RunStateDeadLetter,
			wantError:  "boom",
			wantMasked: 1,
		},
		{
			name:      "RUNS-142 reject ends a run failed at the job cap",
			limits:    reject,
			store:     fakeStore{job: 2},
			wantState: domain.RunStateFailed,
			wantError: overflowed,
		},
		{
			name:      "RUNS-142 reject ends a run failed at the project cap",
			limits:    reject,
			store:     fakeStore{project: 5},
			wantState: domain.RunStateFailed,
			wantError: overflowed,
		},
		{
			name:      "RUNS-142 a count that fails dead-letters the run",
			limits:    reject,
			store:     fakeStore{job: 2, countErr: errors.New("db down")},
			wantState: domain.RunStateDeadLetter,
			wantError: "boom",
		},
		{
			name:      "RUNS-142 a mask that fails dead-letters the run",
			limits:    perJob,
			store:     fakeStore{job: 2, maskErr: errors.New("db down")},
			wantState: domain.RunStateDeadLetter,
			wantError: "boom",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			store := tt.store

			state, runError := deadletter.NewCap(&store, tt.limits, nil).Target(context.Background(), run, "boom")

			assert.Equal(t, tt.wantState, state)
			assert.Equal(t, tt.wantError, runError)
			assert.Equal(t, tt.wantMasked, store.masked)
		})
	}

	t.Run("RUNS-142 no cap counts nothing", func(t *testing.T) {
		t.Parallel()
		store := &fakeStore{job: 100}

		state, _ := deadletter.NewCap(store, deadletter.Limits{Policy: deadletter.Reject}, nil).
			Target(context.Background(), run, "boom")

		assert.Equal(t, domain.RunStateDeadLetter, state)
		assert.Zero(t, store.counts)
	})

	t.Run("RUNS-142 a nil cap dead-letters the run", func(t *testing.T) {
		t.Parallel()
		var limit *deadletter.Cap

		state, runError := limit.In(&fakeStore{}).Target(context.Background(), run, "boom")

		assert.Equal(t, domain.RunStateDeadLetter, state)
		assert.Equal(t, "boom", runError)
	})

	t.Run("RUNS-142 a cap bound to a transaction reads and writes through it", func(t *testing.T) {
		t.Parallel()
		pool, tx := &fakeStore{}, &fakeStore{job: 2}

		deadletter.NewCap(pool, perJob, nil).In(tx).Target(context.Background(), run, "boom")

		assert.Equal(t, 1, tx.masked)
		assert.Zero(t, pool.counts)
	})
}

func TestLimitsRefusesTrigger(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	reject := deadletter.Limits{MaxPerJob: 2, MaxPerProject: 5, Policy: deadletter.Reject}

	t.Run("RUNS-236 reject refuses while either cap is full", func(t *testing.T) {
		t.Parallel()
		for _, store := range []*fakeStore{{job: 2}, {project: 5}} {
			refused, err := reject.RefusesTrigger(ctx, store, "p", "j")
			require.NoError(t, err)
			assert.True(t, refused)
		}
		refused, err := reject.RefusesTrigger(ctx, &fakeStore{job: 1, project: 4}, "p", "j")
		require.NoError(t, err)
		assert.False(t, refused)
	})

	t.Run("RUNS-236 drop_oldest never refuses and counts nothing", func(t *testing.T) {
		t.Parallel()
		store := &fakeStore{job: 100, project: 100}

		refused, err := deadletter.Limits{MaxPerJob: 2, MaxPerProject: 5}.RefusesTrigger(ctx, store, "p", "j")

		require.NoError(t, err)
		assert.False(t, refused)
		assert.Zero(t, store.counts)
	})

	t.Run("RUNS-236 a count that fails is returned", func(t *testing.T) {
		t.Parallel()
		down := errors.New("db down")

		_, err := reject.RefusesTrigger(ctx, &fakeStore{countErr: down}, "p", "j")

		require.ErrorIs(t, err, down)
	})
}

func TestAttemptLimits(t *testing.T) {
	t.Parallel()

	t.Run("EVT-061 EVT-096 EVT-177 a delivery is exhausted once its attempts reach its limit", func(t *testing.T) {
		t.Parallel()
		assert.False(t, deadletter.Exhausted(2, 3))
		assert.True(t, deadletter.Exhausted(3, 3))
		assert.True(t, deadletter.Exhausted(1, 0))
	})

	t.Run("REC-unmapped an audit dead letter is abandoned at its reclaim limit", func(t *testing.T) {
		t.Parallel()
		assert.False(t, deadletter.ReclaimAbandoned(2, 3))
		assert.True(t, deadletter.ReclaimAbandoned(3, 3))
		assert.False(t, deadletter.ReclaimAbandoned(1000, 0), "zero keeps retrying")
		assert.False(t, deadletter.ReclaimAbandoned(deadletter.AuditReclaimAttempts-1, -1))
		assert.True(t, deadletter.ReclaimAbandoned(deadletter.AuditReclaimAttempts, -1))
	})
}

// FuzzRejectNeverExceedsACap drives runs into and out of a dead-letter queue under the
// reject policy: neither cap is ever passed.
func FuzzRejectNeverExceedsACap(f *testing.F) {
	f.Add(5, 10, uint8(0b10110101))
	f.Add(0, 0, uint8(0))
	f.Fuzz(func(t *testing.T, perJob, perProject int, ops uint8) {
		if perJob < 0 || perProject < 0 || perJob > 1000 || perProject > 1000 {
			return
		}
		store := &fakeStore{}
		limit := deadletter.NewCap(store, deadletter.Limits{
			MaxPerJob: perJob, MaxPerProject: perProject, Policy: deadletter.Reject,
		}, nil)
		depth := 0
		for i := range uint8(8) {
			if ops&(1<<i) != 0 {
				if state, _ := limit.Target(context.Background(), run, "boom"); state == domain.RunStateDeadLetter {
					depth++
				}
			} else if depth > 0 {
				depth--
			}
			store.job, store.project = depth, depth
		}
		if perJob > 0 {
			assert.LessOrEqual(t, depth, perJob)
		}
		if perProject > 0 {
			assert.LessOrEqual(t, depth, perProject)
		}
	})
}

// FuzzRejectEndsFailedExactlyAtTheCap compares every depth with every cap.
func FuzzRejectEndsFailedExactlyAtTheCap(f *testing.F) {
	f.Add(5, 10)
	f.Add(10, 10)
	f.Add(15, 10)
	f.Fuzz(func(t *testing.T, depth, limit int) {
		if depth < 0 || limit < 0 || depth > 1<<20 || limit > 1<<20 {
			return
		}
		limits := deadletter.Limits{MaxPerJob: limit, Policy: deadletter.Reject}

		state, _ := deadletter.NewCap(&fakeStore{job: depth}, limits, nil).Target(context.Background(), run, "boom")

		assert.Equal(t, limit > 0 && depth >= limit, state == domain.RunStateFailed)
	})
}
