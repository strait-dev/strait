package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// fakeHeldRuns serves held runs in order, like the pager over the runs table.
type fakeHeldRuns struct {
	mu        sync.Mutex
	runs      []domain.JobRun
	unmet     map[string]bool
	checkErr  map[string]error
	moveErr   error
	conflicts map[string]bool

	afters []*store.HeldRunCursor
	moves  []store.RunMove
}

func newFakeHeldRuns(n int) *fakeHeldRuns {
	f := &fakeHeldRuns{
		unmet:     map[string]bool{},
		checkErr:  map[string]error{},
		conflicts: map[string]bool{},
	}
	base := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	for i := range n {
		f.runs = append(f.runs, domain.JobRun{
			ID:        fmt.Sprintf("run-%02d", i),
			Status:    domain.RunStateWaiting,
			CreatedAt: base.Add(time.Duration(i) * time.Second),
		})
	}
	return f
}

func (f *fakeHeldRuns) ListHeldRuns(_ context.Context, _ store.SystemScope, after *store.HeldRunCursor, limit int) ([]domain.JobRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.afters = append(f.afters, after)
	var page []domain.JobRun
	for i := range f.runs {
		run := f.runs[i]
		if after != nil && !run.CreatedAt.After(after.CreatedAt) {
			continue
		}
		page = append(page, run)
		if len(page) == limit {
			break
		}
	}
	return page, nil
}

func (f *fakeHeldRuns) AreJobDependenciesSatisfied(_ context.Context, run *domain.JobRun) (bool, error) {
	if err := f.checkErr[run.ID]; err != nil {
		return false, err
	}
	return !f.unmet[run.ID], nil
}

func (f *fakeHeldRuns) UpdateRunStatus(_ context.Context, id string, from, to domain.RunStateName, _ map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.moveErr != nil {
		return f.moveErr
	}
	if f.conflicts[id] {
		return store.ErrRunConflict
	}
	f.moves = append(f.moves, store.RunMove{RunID: id, From: from, To: to})
	return nil
}

func (f *fakeHeldRuns) movesSnapshot() []store.RunMove {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]store.RunMove(nil), f.moves...)
}

func heldMoveIDs(moves []store.RunMove) []string {
	ids := make([]string, 0, len(moves))
	for i := range moves {
		move := moves[i]
		ids = append(ids, move.RunID)
	}
	return ids
}

func leaderLocker() *fakeLocker { return &fakeLocker{acquireOK: true} }

func newTestRelease(s DependencyReleaseStore, cfg DependencyReleaseConfig) *DependencyRelease {
	return NewDependencyRelease(s, cfg).WithAdvisoryLocker(leaderLocker())
}

// DEPREL-010: the sweep queues the held runs whose dependencies are met, from waiting to queued,
// and leaves the others held.
func TestDependencyRelease_QueuesOnlyRunsWhoseDependenciesAreMet(t *testing.T) {
	t.Parallel()
	s := newFakeHeldRuns(3)
	s.unmet["run-01"] = true

	released, err := newTestRelease(s, DependencyReleaseConfig{}).RunOnce(context.Background())
	require.NoError(t, err)

	assert.Equal(t, 2, released)
	assert.Equal(t, []string{"run-00", "run-02"}, heldMoveIDs(s.moves))
	for _, move := range s.moves {
		assert.Equal(t, domain.RunStateWaiting, move.From)
		assert.Equal(t, domain.RunStateQueued, move.To)
		assert.Zero(t, move.Claim, "a held run has no claim to fence on")
	}
}

// DEPREL-011: a run that left waiting between the read and the write is the write's conflict,
// which is no error and no release.
func TestDependencyRelease_ConflictIsNotAnError(t *testing.T) {
	t.Parallel()
	s := newFakeHeldRuns(2)
	s.conflicts["run-00"] = true

	released, err := newTestRelease(s, DependencyReleaseConfig{}).RunOnce(context.Background())
	require.NoError(t, err)

	assert.Equal(t, 1, released)
}

// DEPREL-012: a run whose check fails is left for the next pass and does not hold back the rest.
func TestDependencyRelease_CheckFailureSkipsOneRun(t *testing.T) {
	t.Parallel()
	s := newFakeHeldRuns(3)
	s.checkErr["run-00"] = errors.New("database busy")

	released, err := newTestRelease(s, DependencyReleaseConfig{}).RunOnce(context.Background())

	require.Error(t, err)
	assert.Contains(t, err.Error(), "run-00")
	assert.Equal(t, 2, released)
	assert.Equal(t, []string{"run-01", "run-02"}, heldMoveIDs(s.moves))
}

// DEPREL-013: a pass reads a bounded number of pages and the next one resumes after the last run
// it read, so a backlog larger than one pass is read to its end and then again from the start.
func TestDependencyRelease_PassesResumeAfterTheCursor(t *testing.T) {
	t.Parallel()
	s := newFakeHeldRuns(5)
	for _, run := range s.runs {
		s.unmet[run.ID] = true
	}
	d := newTestRelease(s, DependencyReleaseConfig{PageSize: 2, PagesPerPass: 2})
	ctx := context.Background()

	_, err := d.RunOnce(ctx)
	require.NoError(t, err)
	require.Len(t, s.afters, 2)
	assert.Nil(t, s.afters[0])
	assert.Equal(t, "run-01", s.afters[1].ID, "the second page starts after the first page's last run")

	s.afters = nil
	_, err = d.RunOnce(ctx)
	require.NoError(t, err)
	require.Len(t, s.afters, 1, "a short page ends the backlog and the pass")
	assert.Equal(t, "run-03", s.afters[0].ID, "the next pass resumes where the last stopped")

	s.afters = nil
	_, err = d.RunOnce(ctx)
	require.NoError(t, err)
	assert.Nil(t, s.afters[0], "a pass after the end starts from the oldest run")
}

// DEPREL-014: a process that does not hold the leader lock reads and writes nothing.
func TestDependencyRelease_FollowerDoesNothing(t *testing.T) {
	t.Parallel()
	s := newFakeHeldRuns(3)
	d := NewDependencyRelease(s, DependencyReleaseConfig{}).WithAdvisoryLocker(&fakeLocker{acquireOK: false})

	released, err := d.RunOnce(context.Background())
	require.NoError(t, err)

	assert.Zero(t, released)
	assert.Empty(t, s.afters)
	assert.Empty(t, s.moves)
}

// DEPREL-015: a batch that fails is read again by the next pass, not skipped.
func TestDependencyRelease_FailedBatchIsReadAgain(t *testing.T) {
	t.Parallel()
	s := newFakeHeldRuns(2)
	s.moveErr = errors.New("connection reset")
	d := newTestRelease(s, DependencyReleaseConfig{PageSize: 2})
	ctx := context.Background()

	released, err := d.RunOnce(ctx)
	require.ErrorIs(t, err, s.moveErr)
	assert.Zero(t, released)

	s.moveErr = nil
	s.afters = nil
	released, err = d.RunOnce(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, released)
	assert.Nil(t, s.afters[0], "the pass starts on the page that failed")
}

// DEPREL-016: a store without runs to release is a quiet pass.
func TestDependencyRelease_NothingHeld(t *testing.T) {
	t.Parallel()
	s := newFakeHeldRuns(0)

	released, err := newTestRelease(s, DependencyReleaseConfig{}).RunOnce(context.Background())

	require.NoError(t, err)
	assert.Zero(t, released)
	assert.Empty(t, s.moves)
}

// DEPREL-017: the loop ends with its context.
func TestDependencyRelease_RunStopsWithContext(t *testing.T) {
	t.Parallel()
	s := newFakeHeldRuns(1)
	d := newTestRelease(s, DependencyReleaseConfig{Interval: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		d.Job().Run(ctx)
		close(done)
	}()

	require.Eventually(t, func() bool { return len(s.movesSnapshot()) > 0 }, time.Second, time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after its context ended")
	}
}
