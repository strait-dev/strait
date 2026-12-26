//go:build integration

package workers

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// workerPlaneAppRole is the worker plane as the server runs it: the
// application role with row level security on, and no way to run a statement
// across projects except the credential lookup. Its platform pool is closed, so
// any statement that asks for another platform reason fails instead of quietly
// reaching every project.
func workerPlaneAppRole(t *testing.T, ctx context.Context, env *testutil.TestEnv) *store.Queries {
	t.Helper()
	_, err := env.DB.Pool.Exec(ctx, `SELECT strait_grant_app_role('strait_app')`)
	require.NoError(t, err)
	cfg := env.DB.Pool.Config()
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	own, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(own.Close)
	platform, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	platform.Close()
	return store.New(store.NewScopedPool(own, platform, false))
}

// seedWorkerPlaneProject creates a project with a worker key and one run that
// is waiting for a worker.
func seedWorkerPlaneProject(t *testing.T, ctx context.Context, owner *store.Queries, label string) (projectID, rawKey string, job *domain.Job, run *domain.JobRun) {
	t.Helper()
	projectID = testutil.ID("proj-" + label + "-" + uuid.Must(uuid.NewV7()).String())
	rawKey = "strait_scope" + label + strings.ReplaceAll(uuid.Must(uuid.NewV7()).String(), "-", "")
	seedGRPCAPIKey(t, ctx, owner, projectID, testutil.ID("key-"+projectID), rawKey)
	job = testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
	job.Queue = "default"
	require.NoError(t, owner.CreateJob(ctx, job))
	run = testutil.BuildRun(job, nil)
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, owner.CreateRun(ctx, run))
	return projectID, rawKey, job, run
}

func runStatus(t *testing.T, ctx context.Context, env *testutil.TestEnv, runID string) string {
	t.Helper()
	var status string
	require.NoError(t, env.DB.Pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, runID).Scan(&status))
	return status
}

// TestIntegration_WorkerPlane_ProjectScopedSession proves that a worker session
// reaches only the rows of the project its credential grants. The session runs
// as the application role; it has no platform pool, so the whole of a normal
// session (connect, claim, ack, log, result, close) must hold on the project
// scope alone, and a session of one project can neither read nor change the
// rows of another.
func TestIntegration_WorkerPlane_ProjectScopedSession(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	owner := store.New(env.DB.Pool)
	app := workerPlaneAppRole(t, ctx, env)

	projectA, keyA, jobA, runA := seedWorkerPlaneProject(t, ctx, owner, "a")
	projectB, _, _, runB := seedWorkerPlaneProject(t, ctx, owner, "b")

	// A worker of project B that happens to use the id a worker of A will use.
	const workerID = "scoped-worker"
	require.NoError(t, owner.RegisterWorker(ctx, &domain.Worker{
		ID: workerID, ProjectID: projectB, QueueName: "default", Hostname: "b-host", Version: "1.0",
		Status: domain.WorkerStatusActive,
	}))

	svc := newIntegrationService(app, &noopPublisher{})
	dispatcher := NewWorkerDispatcher(svc.registry, owner, "scoped-session-jwt-signing-key-0001", svc.resultChannels)

	live := startLiveStream(t, svc, keyA, workerID, []string{"default"}, 2)
	live.send(heartbeatMessage())

	dispatchCtx, cancelDispatch := context.WithTimeout(ctx, 20*time.Second)
	defer cancelDispatch()
	dispatched := make(chan error, 1)
	go func() {
		_, err := dispatcher.WorkerDispatch(dispatchCtx, runA, jobA)
		dispatched <- err
	}()

	var assignment *workerv1.TaskAssignment
	select {
	case msg := <-live.stream.sentCh:
		assignment = msg.GetTaskAssignment()
		require.NotNil(t, assignment, "the claim arrives as a task assignment")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "no assignment pushed to the worker")
	}

	t.Run("WRK-084 a result and a log line naming another project's run change nothing", func(t *testing.T) {
		before := runStatus(t, ctx, env, runB.ID)
		live.send(logLineMessage(runB.ID))
		live.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
			RunId: runB.ID, Status: "success", OutputJson: []byte(`{"forged":true}`),
			AssignmentId: assignment.AssignmentId, Attempt: assignment.Attempt,
		}}})
		live.requireOpen(t, 300*time.Millisecond)
		assert.Equal(t, before, runStatus(t, ctx, env, runB.ID), "the run of the other project is untouched")
		assert.Equal(t, string(domain.WorkerStatusActive), workerRowStatus(t, ctx, env, projectB, workerID),
			"the worker row of the other project is untouched")
	})

	t.Run("WRK-140 the whole session holds on the project scope alone", func(t *testing.T) {
		live.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Ack{Ack: &workerv1.Acknowledged{Id: runA.ID}}})
		require.Eventually(t, func() bool {
			return workerTaskRowStatus(t, ctx, env, assignment.AssignmentId) == string(domain.WorkerTaskStatusAccepted)
		}, 5*time.Second, 20*time.Millisecond, "the ack moves the task to accepted")
		live.send(logLineMessage(runA.ID))
		live.send(heartbeatMessage())
		live.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
			RunId: runA.ID, Status: "success", OutputJson: []byte(`{"done":true}`),
			AssignmentId: assignment.AssignmentId, Attempt: assignment.Attempt, DurationMs: 12,
		}}})
		select {
		case err := <-dispatched:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the result did not reach the waiting call")
		}
		close(live.stream.recvCh)
		require.NoError(t, ignoreEOF(live.requireEnds(t, 5*time.Second)), "the session ends clean")
		assert.Equal(t, string(domain.WorkerStatusOffline), workerRowStatus(t, ctx, env, projectA, workerID),
			"closing the stream sets the worker of the key's project offline")
		assert.Equal(t, string(domain.WorkerStatusActive), workerRowStatus(t, ctx, env, projectB, workerID),
			"the worker of the same id in the other project stays as it was (WRK-100)")
	})

	t.Run("DB-025 a statement by id in one project's session cannot read or change another project's rows", func(t *testing.T) {
		sessionA := store.ProjectScopedContext(ctx, projectA)

		_, err := app.GetRun(sessionA, runB.ID)
		require.Error(t, err, "a run of another project is not found")

		before := runStatus(t, ctx, env, runB.ID)
		err = app.UpdateRunStatus(sessionA, runB.ID, domain.RunStateName(before), domain.RunStateCompleted, nil)
		require.Error(t, err, "a transition of another project's run is refused")
		assert.Equal(t, before, runStatus(t, ctx, env, runB.ID))
	})
}
