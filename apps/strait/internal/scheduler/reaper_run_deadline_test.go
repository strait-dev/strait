package scheduler

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type deadlineReaperStore struct {
	*mockReaperStore
	past          []domain.JobRun
	canceledUnder []string
}

func (s *deadlineReaperStore) ListRunsPastDeadline(context.Context) ([]domain.JobRun, error) {
	return s.past, nil
}

func (s *deadlineReaperStore) CancelDescendantsOfRuns(_ context.Context, parentIDs []string, _ time.Time, _ string) (int64, error) {
	s.canceledUnder = append(s.canceledUnder, parentIDs...)
	return int64(len(parentIDs)), nil
}

func TestReaper_ReapRunDeadlines(t *testing.T) {
	t.Parallel()

	for row, state := range map[string]domain.RunStateName{
		"RUNS-127": domain.RunStateRunning,
		"RUNS-128": domain.RunStateWaiting,
		"RUNS-129": domain.RunStateQueued,
		"RUNS-233": domain.RunStatePaused,
	} {
		t.Run(row+" a "+string(state)+" run past its run timeout ends timed_out and its children are canceled", func(t *testing.T) {
			t.Parallel()
			var moves []string
			store := &deadlineReaperStore{
				past: []domain.JobRun{{ID: "run-1", JobID: "job-1", Status: state, Attempt: 1}},
				mockReaperStore: &mockReaperStore{
					updateRunStatusFn: func(_ context.Context, id string, from, to domain.RunStateName, _ map[string]any) error {
						require.NoError(t, domain.CheckRunMove(from, to))
						moves = append(moves, id+":"+string(from)+">"+string(to))
						return nil
					},
				},
			}

			NewReaper(store, time.Second, 30*time.Second, 0, 0, false, nil).reapRunDeadlines(context.Background())

			assert.Equal(t, []string{"run-1:" + string(state) + ">timed_out"}, moves)
			assert.Equal(t, []string{"run-1"}, store.canceledUnder)
		})
	}
}
