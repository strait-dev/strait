//go:build integration

package scheduler_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
)

// fireOrderQueue records the project of each run in the order they are written.
type fireOrderQueue struct {
	queue.Queue

	mu       sync.Mutex
	projects []string
}

func (q *fireOrderQueue) EnqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
	q.mu.Lock()
	q.projects = append(q.projects, run.ProjectID)
	q.mu.Unlock()
	return q.Queue.EnqueueInTx(ctx, tx, run)
}

// seedDueDebounces writes count due triggers of the job, the first due age ago
// and each later one a millisecond after it.
func seedDueDebounces(t *testing.T, ctx context.Context, job *domain.Job, count int, age time.Duration) {
	t.Helper()
	_, err := getTestDB(t).Pool.Exec(ctx, `
		INSERT INTO debounce_pending (job_id, project_id, environment_id, debounce_key, payload, fire_at)
		SELECT j.id, j.project_id, j.environment_id, 'key-' || n, '{}', now() - $2::interval + n * interval '1 millisecond'
		FROM jobs j, generate_series(1, $3::int) AS n
		WHERE j.id = $1`, job.ID, age, count)
	require.NoError(t, err)
}

func pendingDebounces(t *testing.T, ctx context.Context, jobID string) int {
	t.Helper()
	return intCount(t, ctx, `SELECT count(*) FROM debounce_pending WHERE job_id = $1 AND fire_at <= now()`, jobID)
}

func TestIntegration_DebouncePollerBacklog(t *testing.T) {
	setup := func(t *testing.T) (context.Context, *store.Queries) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		t.Cleanup(cancel)
		intTestClean(t, ctx)
		return ctx, intTestStore(t)
	}

	t.Run("RUNS-390 one pass fires every due trigger of a project", func(t *testing.T) {
		ctx, st := setup(t)
		job := intCreateJob(t, ctx, st, testutil.ID("proj-debounce-backlog"))
		seedDueDebounces(t, ctx, job, 350, time.Hour)

		require.NoError(t, scheduler.NewDebouncePoller(st, intTestQueue(t), time.Second).Job().RunOnce(ctx))

		assert.Zero(t, pendingDebounces(t, ctx, job.ID))
		assert.Equal(t, 350, intCount(t, ctx, `SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID))
	})

	t.Run("RUNS-391 a backlog of one project does not delay another project's triggers", func(t *testing.T) {
		ctx, st := setup(t)
		busy := intCreateJob(t, ctx, st, testutil.ID("proj-debounce-busy"))
		quiet := intCreateJob(t, ctx, st, testutil.ID("proj-debounce-quiet"))
		seedDueDebounces(t, ctx, busy, 350, time.Hour)
		seedDueDebounces(t, ctx, quiet, 20, time.Minute)
		q := &fireOrderQueue{Queue: intTestQueue(t)}

		require.NoError(t, scheduler.NewDebouncePoller(st, q, time.Second).Job().RunOnce(ctx))

		assert.Zero(t, pendingDebounces(t, ctx, busy.ID))
		assert.Zero(t, pendingDebounces(t, ctx, quiet.ID))
		last := 0
		for i, projectID := range q.projects {
			if projectID == quiet.ProjectID {
				last = i
			}
		}
		assert.Less(t, last, store.DueDebouncePage, "the quiet project fires within the first page")
	})

	t.Run("RUNS-392 a job at its rate limit puts off one trigger a pass and does not hold the project's other jobs", func(t *testing.T) {
		ctx, st := setup(t)
		limited := intCreateJob(t, ctx, st, testutil.ID("proj-debounce-limited"), func(j *domain.Job) {
			j.RateLimitMax = 10
			j.RateLimitWindowSecs = 3600
		})
		other := intCreateJob(t, ctx, st, limited.ProjectID)
		seedDueDebounces(t, ctx, limited, 150, time.Hour)
		seedDueDebounces(t, ctx, other, 150, time.Minute)

		require.NoError(t, scheduler.NewDebouncePoller(st, intTestQueue(t), time.Second).Job().RunOnce(ctx))

		assert.Equal(t, 10, intCount(t, ctx, `SELECT count(*) FROM runs WHERE definition_id = $1`, limited.ID))
		assert.Equal(t, 139, pendingDebounces(t, ctx, limited.ID), "the triggers behind the refused one stay due")
		assert.Zero(t, pendingDebounces(t, ctx, other.ID), "the other job of the project is not held back")
	})
}
