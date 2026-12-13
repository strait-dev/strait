package workers

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestAssignmentIdempotencyKey(t *testing.T) {
	t.Parallel()

	t.Run("DISP-073 every attempt of a run derives the same key", func(t *testing.T) {
		t.Parallel()
		first, err := assignmentIdempotencyKey(context.Background(), &domain.JobRun{ID: "run-1", ProjectID: "proj-1", Attempt: 1})
		require.NoError(t, err)
		later, err := assignmentIdempotencyKey(context.Background(), &domain.JobRun{ID: "run-1", ProjectID: "proj-1", Attempt: 4})
		require.NoError(t, err)
		other, err := assignmentIdempotencyKey(context.Background(), &domain.JobRun{ID: "run-2", ProjectID: "proj-1", Attempt: 1})
		require.NoError(t, err)

		assert.NotEmpty(t, first)
		assert.Equal(t, first, later)
		assert.NotEqual(t, first, other)
	})

	t.Run("DISP-155 the caller's key is used as is", func(t *testing.T) {
		t.Parallel()
		ctx := WithIdempotencyKey(context.Background(), "ik_from_caller")

		key, err := assignmentIdempotencyKey(ctx, &domain.JobRun{ID: "run-1", ProjectID: "proj-1"})

		require.NoError(t, err)
		assert.Equal(t, "ik_from_caller", key)
	})

	t.Run("DISP-072 no assignment is built without a run token", func(t *testing.T) {
		t.Parallel()
		d := &WorkerDispatcher{}

		assignment, err := buildAssignmentFor(d,
			&domain.JobRun{ID: "run-1", ProjectID: "proj-1"},
			&domain.Job{ID: "job-1", Slug: "job", Queue: "q", TimeoutSecs: 30},
			"task-1",
		)

		require.ErrorIs(t, err, errNoRunTokenKey)
		assert.Nil(t, assignment)
	})
}
