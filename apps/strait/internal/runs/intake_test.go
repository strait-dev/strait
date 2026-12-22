package runs_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

type fakeIntakeQueue struct {
	fakeQueue

	batches int
	heldBy  []string
}

func (q *fakeIntakeQueue) CreateRunsInTx(_ context.Context, _ store.DBTX, batch []*domain.JobRun, _ bool) ([]string, error) {
	q.batches++
	if q.heldBy != nil {
		return q.heldBy, nil
	}
	return make([]string, len(batch)), nil
}

// The keys other runs hold are looked up for the job of the first run, so a run of another job
// was answered with a conflict, or with a run of the wrong job.
func TestCreateBatch_RefusesRunsOfMoreThanOneJob(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(*domain.JobRun){
		"RUNS-520 another job":     func(run *domain.JobRun) { run.JobID = "job-2" },
		"RUNS-520 another project": func(run *domain.JobRun) { run.ProjectID = "proj-2" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := &fakeIntakeQueue{}
			batch := []*domain.JobRun{testRun("a"), testRun("b"), testRun("c")}
			change(batch[2])

			_, err := runs.NewTriggerer(&fakeStore{}, queue).CreateBatch(t.Context(), runs.IntakeRequest{Runs: batch, Tx: fakeTx{}})

			require.ErrorIs(t, err, runs.ErrMixedBatch)
			var mixed *runs.MixedBatchError
			require.ErrorAs(t, err, &mixed)
			assert.Equal(t, 2, mixed.Index)
			assert.Zero(t, queue.batches, "nothing is written")
		})
	}
}
