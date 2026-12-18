package queue

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/usage"
)

// lockRecorder records the locks an admission takes, in order.
type lockRecorder struct {
	*usage.MemoryStore

	locks []string
}

func (r *lockRecorder) Lock(_ context.Context, _ usage.DBTX, key string) error {
	r.locks = append(r.locks, key)
	return nil
}

// USE-206: each admission locks the limit of its project until the transaction ends, so two
// batches that hold the same projects in another order must lock them in one order.
func TestUsageRunAdmissionLocksProjectsInOneOrder_USE206(t *testing.T) {
	t.Parallel()
	limits, err := usage.ParseLimits(`{"default":{"runs_per_day":10}}`)
	require.NoError(t, err)

	lock := func(t *testing.T, projects ...string) []string {
		t.Helper()
		recorder := &lockRecorder{MemoryStore: usage.NewMemoryStore()}
		svc, err := usage.New(usage.Options{Store: recorder, Limits: limits})
		require.NoError(t, err)
		runs := make([]*domain.JobRun, len(projects))
		for i, project := range projects {
			runs[i] = &domain.JobRun{ProjectID: project}
		}
		require.NoError(t, UsageRunAdmission(svc)(t.Context(), nil, runs))
		return recorder.locks
	}

	first, second := lock(t, "b", "a", "c", "b"), lock(t, "c", "b", "a")

	assert.Equal(t, []string{"usage:a:runs", "usage:b:runs", "usage:c:runs"}, first, "one lock for each project")
	assert.Equal(t, first, second)
}
