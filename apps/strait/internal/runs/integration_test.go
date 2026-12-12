//go:build integration

package runs_test

import (
	"context"
	"log"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil"
)

var (
	integrationDB     *testutil.TestDB
	integrationDBOnce sync.Once
)

type integrationEnv struct {
	db      *testutil.TestDB
	store   *store.Queries
	queue   *queue.PgQueQueue
	service *runs.Service
}

func newIntegrationEnv(t *testing.T) integrationEnv {
	t.Helper()
	ctx := context.Background()
	integrationDBOnce.Do(func() {
		var err error
		integrationDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "runs")
		if err != nil {
			log.Fatalf("setup test db: %v", err)
		}
	})
	require.NotNil(t, integrationDB)
	require.NoError(t, integrationDB.CleanTables(ctx))

	st := store.NewWithContextRouting(integrationDB.Pool)
	q := queue.NewPgQueQueue(integrationDB.Pool, queue.NewPostgresRunWriter(integrationDB.Pool), queue.PgQueConfig{
		ConsumerName: "runs-" + uuid.Must(uuid.NewV7()).String(),
	})
	return integrationEnv{db: integrationDB, store: st, queue: q, service: runs.NewService(st, q)}
}

func (e integrationEnv) job(t *testing.T, projectLabel string) *domain.Job {
	t.Helper()
	projectID := testutil.ID(projectLabel)
	return testutil.MustCreateJob(t, context.Background(), e.store, &testutil.JobOpts{ProjectID: &projectID})
}

func (e integrationEnv) trigger(t *testing.T, job *domain.Job, key string) runs.TriggerResult {
	t.Helper()
	got, err := e.service.Trigger(context.Background(), runs.TriggerRequest{
		Run: testutil.BuildRun(job, &testutil.RunOpts{IdempotencyKey: &key}),
		Job: job,
	})
	require.NoError(t, err)
	return got
}

func (e integrationEnv) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, e.db.Pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

func (e integrationEnv) move(t *testing.T, runID string, from, to domain.RunStateName, fields map[string]any) {
	t.Helper()
	require.NoError(t, e.store.UpdateRunStatus(context.Background(), runID, from, to, fields))
}

func (e integrationEnv) finish(t *testing.T, runID string, to domain.RunStateName) {
	t.Helper()
	fields := map[string]any{"finished_at": time.Now().UTC()}
	if to == domain.RunStateCanceled {
		e.move(t, runID, domain.RunStateQueued, to, fields)
		return
	}
	if to == domain.RunStateDeadLetter {
		fields["failure_reason"] = domain.FailureReasonJobError
	}
	e.move(t, runID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now().UTC()})
	e.move(t, runID, domain.RunStateRunning, to, fields)
}
