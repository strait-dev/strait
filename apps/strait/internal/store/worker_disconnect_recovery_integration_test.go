//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestIntegration_RequeueOpenWorkerTasks_RequeuesExecutingRuns(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID := testutil.ID("proj-disconnect-recovery")
	workerID := "worker-disconnect-recovery"
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: "org-1", Name: "disconnect-recovery",
	},
	))

	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{
		ProjectID: &projectID,
	})
	require.NoError(t, q.RegisterWorker(ctx, &domain.
		Worker{
		ID: workerID,

		ProjectID: projectID,
		QueueName: "default", Hostname: "host", Version: "1.0",

		Status: domain.WorkerStatusActive,
	}))

	executing := domain.RunStateRunning
	run := testutil.BuildRun(job, &testutil.RunOpts{
		ID:     new(testutil.ID("run-disconnect-recovery")),
		Status: &executing,
	})
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx,
		run))
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID:       testutil.ID("task-disconnect-recovery"),
		WorkerID: workerID, RunID: run.ID, ProjectID: projectID,

		Status: domain.WorkerTaskStatusAssigned,
	}))

	attemptBefore := run.Attempt

	lost, err := q.RequeueOpenWorkerTasks(ctx, workerID, projectID, "worker disconnected before reporting result")
	require.NoError(t, err)
	require.EqualValues(t, 1, lost.Tasks)

	gotRun, err := q.GetRun(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		RunStateQueued,
		gotRun.
			Status)
	// DUR-047: the attempt that the disconnected worker lost counts, so the
	// requeued dispatch is a new attempt.
	require.Equal(t, attemptBefore+1, gotRun.Attempt)
	require.Equal(t, "worker disconnected before reporting result",

		gotRun.Error)
	require.False(t, gotRun.
		StartedAt !=
		nil ||
		gotRun.FinishedAt !=

			nil || gotRun.HeartbeatAt !=
		nil)

	gotTask, err := q.GetWorkerTask(ctx, testutil.ID("task-disconnect-recovery"))
	require.NoError(t, err)
	require.Equal(t, domain.
		WorkerTaskStatusFailed,

		gotTask.
			Status)
	require.NotNil(t, gotTask.
		FinishedAt,
	)
}

func TestIntegration_RequeueLostWorkerRunReleasesItsClaim(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	t.Run("RUNS-274 a disconnect frees the slot and ends the claim", func(t *testing.T) {
		fixture := seedClaimedWorkerTask(t, ctx, env, "disconnect")

		lost, err := fixture.q.RequeueOpenWorkerTasks(ctx, fixture.workerID, fixture.projectID, "worker disconnected before reporting result")
		require.NoError(t, err)
		require.EqualValues(t, 1, lost.Tasks)

		assertWorkerRecoveryEndedClaim(t, ctx, env, fixture)
	})

	t.Run("RUNS-274 a stale worker's run is returned and loses its claim", func(t *testing.T) {
		fixture := seedClaimedWorkerTask(t, ctx, env, "stale")
		_, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = NOW() - INTERVAL '1 hour' WHERE id = $1`, fixture.workerID)
		require.NoError(t, err)

		lost, err := fixture.q.RecoverStaleWorkerTasks(ctx, time.Now().Add(-5*time.Minute), "stale worker heartbeat")
		require.NoError(t, err)
		require.EqualValues(t, 1, lost.Tasks)
		require.Contains(t, lost.RequeuedRunIDs, fixture.runID)

		assertWorkerRecoveryEndedClaim(t, ctx, env, fixture)
	})

	t.Run("DUR-061 a run lost on its last attempt stays running for the reaper", func(t *testing.T) {
		fixture := seedClaimedWorkerTask(t, ctx, env, "last-attempt")
		_, err := env.DB.Pool.Exec(ctx, `
			UPDATE runs r SET attempt = j.max_attempts FROM jobs j
			WHERE j.id = r.definition_id AND r.id = $1`, fixture.runID)
		require.NoError(t, err)

		lost, err := fixture.q.RequeueOpenWorkerTasks(ctx, fixture.workerID, fixture.projectID, "worker disconnected before reporting result")
		require.NoError(t, err)
		require.EqualValues(t, 1, lost.Tasks, "the task is given up")

		run, err := fixture.q.GetRun(ctx, fixture.runID)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateRunning, run.Status)
		task, err := fixture.q.GetWorkerTask(ctx, fixture.taskID)
		require.NoError(t, err)
		require.Equal(t, domain.WorkerTaskStatusFailed, task.Status)
	})
}

func TestIntegration_RequeueOpenWorkerTasks_SkipsResultReceivedRuns(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID := testutil.ID("proj-disconnect-result-received")
	workerID := "worker-disconnect-result-received"
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: "org-1", Name: "disconnect-result-received",
	}))

	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{
		ProjectID: &projectID,
	})
	require.NoError(t, q.RegisterWorker(ctx, &domain.
		Worker{
		ID: workerID,

		ProjectID: projectID,
		QueueName: "default", Hostname: "host", Version: "1.0",

		Status: domain.WorkerStatusActive,
	}))

	executing := domain.RunStateRunning
	run := testutil.BuildRun(job, &testutil.RunOpts{
		ID:     new(testutil.ID("run-disconnect-result-received")),
		Status: &executing,
	})
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx,
		run))
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID:       testutil.ID("task-disconnect-result-received"),
		WorkerID: workerID,
		RunID:    run.ID, ProjectID: projectID, Status: domain.WorkerTaskStatusAssigned,
	}))

	marked, err := q.RecordWorkerAnswer(ctx, store.WorkerAnswer{
		TaskID: testutil.ID("task-disconnect-result-received"), WorkerID: workerID, ProjectID: projectID, RunID: run.ID, Attempt: 1,
		Status: "success",
	})
	require.NoError(t, err)
	require.True(t, marked.Stored)

	lost, err := q.RequeueOpenWorkerTasks(ctx, workerID, projectID, "worker disconnected before reporting result")
	require.NoError(t, err)
	require.EqualValues(t, 0, lost.Tasks)

	gotRun, err := q.GetRun(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		RunStateRunning,
		gotRun.
			Status)
	require.Empty(t, gotRun.
		Error,
	)

	gotTask, err := q.GetWorkerTask(ctx, testutil.ID("task-disconnect-result-received"))
	require.NoError(t, err)
	require.Equal(t, domain.
		WorkerTaskStatusResultReceived,

		gotTask.
			Status)
	require.Nil(t, gotTask.
		FinishedAt,
	)
}

func TestIntegration_DeepSecRecoverStaleWorkerTasks_RequeuesExecutingRuns(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID := testutil.ID("proj-stale-worker-recovery")
	workerID := "worker-stale-recovery"
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: "org-stale",
		Name:  "stale recovery",
	}),
	)

	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
	require.NoError(t, q.RegisterWorker(ctx, &domain.
		Worker{
		ID: workerID,

		ProjectID: projectID,
		QueueName: "default", Hostname: "host", Version: "1.0",

		Status: domain.WorkerStatusActive,
	}))

	if _, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = NOW() - INTERVAL '1 hour' WHERE id = $1`, workerID); err != nil {
		require.Failf(t, "test failure",

			"age worker: %v", err)
	}

	executing := domain.RunStateRunning
	run := testutil.BuildRun(job, &testutil.RunOpts{ID: new(testutil.ID("run-stale-recovery")), Status: &executing})
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx,
		run))
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID: testutil.ID("task-stale-recovery"), WorkerID: workerID, RunID: run.ID, ProjectID: projectID,

		Status: domain.WorkerTaskStatusAssigned,
	}))

	lost, err := q.RecoverStaleWorkerTasks(ctx, time.Now().Add(-5*time.Minute), "stale worker heartbeat")
	require.NoError(t, err)
	require.Equal(t, store.LostWorkerTasks{Tasks: 1, RequeuedRunIDs: []string{run.ID}}, lost)

	gotRun, err := q.GetRun(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		RunStateQueued,
		gotRun.
			Status)

	gotTask, err := q.GetWorkerTask(ctx, testutil.ID("task-stale-recovery"))
	require.NoError(t, err)
	require.Equal(t, domain.
		WorkerTaskStatusFailed,

		gotTask.
			Status)
}

type claimedWorkerFixture struct {
	q         *store.Queries
	projectID string
	workerID  string
	runID     string
	taskID    string
}

// seedClaimedWorkerTask creates a running worker-mode run that holds a concurrency slot, with an
// open task on a registered worker.
func seedClaimedWorkerTask(t *testing.T, ctx context.Context, env *testutil.TestEnv, suffix string) claimedWorkerFixture {
	t.Helper()

	q := store.New(env.DB.Pool)
	projectID := testutil.ID("proj-claimed-worker-" + suffix)
	workerID := "worker-claimed-" + suffix
	taskID := testutil.ID("task-claimed-" + suffix)
	runID := testutil.ID("run-claimed-" + suffix)
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-1", Name: "claimed-worker-" + suffix}))

	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
	job.MaxConcurrency = 1
	require.NoError(t, q.CreateJob(ctx, job))
	require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{
		ID: workerID, ProjectID: projectID, QueueName: "default", Hostname: "host", Version: "1.0",
		Status: domain.WorkerStatusActive,
	}))

	running := domain.RunStateRunning
	run := testutil.BuildRun(job, &testutil.RunOpts{ID: &runID, Status: &running})
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx, run))
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID: taskID, WorkerID: workerID, RunID: runID, ProjectID: projectID,
		Status: domain.WorkerTaskStatusAssigned,
	}))

	var slots int
	require.NoError(t, env.DB.Pool.QueryRow(ctx, `SELECT count(*) FROM run_slots WHERE run_id = $1`, runID).Scan(&slots))
	require.Equal(t, 1, slots)

	return claimedWorkerFixture{q: q, projectID: projectID, workerID: workerID, runID: runID, taskID: taskID}
}

func assertWorkerRecoveryEndedClaim(t *testing.T, ctx context.Context, env *testutil.TestEnv, fixture claimedWorkerFixture) {
	t.Helper()

	run, err := fixture.q.GetRun(ctx, fixture.runID)
	require.NoError(t, err)
	require.Equal(t, domain.RunStateQueued, run.Status)
	require.Equal(t, 2, run.Attempt)

	var slots, openAttempts int
	require.NoError(t, env.DB.Pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM run_slots WHERE run_id = $1),
		       (SELECT count(*) FROM run_attempts WHERE run_id = $1 AND outcome IS NULL)`,
		fixture.runID).Scan(&slots, &openAttempts))
	require.Zero(t, slots)
	require.Zero(t, openAttempts)

	// The lost worker's claim no longer writes to the run.
	err = fixture.q.UpdateRunStatus(store.WithRunClaim(ctx, fixture.runID, 1), fixture.runID,
		domain.RunStateRunning, domain.RunStateCompleted, nil)
	require.ErrorIs(t, err, store.ErrRunConflict)

	task, err := fixture.q.GetWorkerTask(ctx, fixture.taskID)
	require.NoError(t, err)
	require.Equal(t, domain.WorkerTaskStatusFailed, task.Status)
}

func TestIntegration_DeepSecRecoverStaleWorkerTasksExcept_SkipsConnectedWorker(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID := testutil.ID("proj-stale-connected-recovery")
	workerID := "worker-stale-but-connected"
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: "org-stale-connected",
		Name:  "stale connected recovery",
	}))

	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	require.NoError(t, q.RegisterWorker(ctx, &domain.
		Worker{
		ID: workerID,

		ProjectID: projectID,
		QueueName: "default", Hostname: "host", Version: "1.0",

		Status: domain.WorkerStatusActive,
	}))

	if _, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = NOW() - INTERVAL '1 hour' WHERE id = $1`, workerID); err != nil {
		require.Failf(t, "test failure",

			"age worker: %v", err)
	}

	executing := domain.RunStateRunning
	run := testutil.BuildRun(job, &testutil.RunOpts{ID: new(testutil.ID("run-stale-connected-recovery")), Status: &executing})
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx,
		run))
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID:       testutil.ID("task-stale-connected-recovery"),
		WorkerID: workerID,
		RunID:    run.ID, ProjectID: projectID,
		Status: domain.WorkerTaskStatusAssigned,
	}))

	activeWorkers := []store.ActiveWorkerRef{{WorkerID: workerID, ProjectID: projectID}}
	lost, err := q.RecoverStaleWorkerTasksExceptRefs(ctx, time.Now().Add(-5*time.Minute), "stale worker heartbeat", activeWorkers)
	require.NoError(t, err)
	require.Zero(t, lost.Tasks)
	require.Empty(t, lost.RequeuedRunIDs)

	gotRun, err := q.GetRun(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		RunStateRunning,
		gotRun.
			Status)

	gotTask, err := q.GetWorkerTask(ctx, testutil.ID("task-stale-connected-recovery"))
	require.NoError(t, err)
	require.Equal(t, domain.
		WorkerTaskStatusAssigned,

		gotTask.
			Status,
	)

	evicted, err := q.EvictStaleWorkersExceptRefs(ctx, time.Now().Add(-5*time.Minute), activeWorkers)
	require.NoError(t, err)
	require.EqualValues(t, 0, evicted)

	worker, err := q.GetWorkerScoped(ctx, scopedProject(projectID), workerID)
	require.NoError(t, err)
	require.Equal(t, domain.
		WorkerStatusActive,

		worker.Status,
	)
}

func TestIntegration_RecoverStaleWorkerTasksExceptRefs_DoesNotCrossTenantByWorkerID(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	q := store.New(env.DB.Pool)
	workerID := "shared-worker-id"
	projectA := testutil.ID("proj-worker-active")
	projectB := testutil.ID("proj-worker-stale")
	for _, projectID := range []string{projectA, projectB} {
		require.NoError(t, q.CreateProject(ctx, &domain.
			Project{
			ID: projectID,

			OrgID: "org-" + projectID,
			Name:  projectID,
		}),
		)
		require.NoError(t, q.RegisterWorker(ctx, &domain.
			Worker{
			ID: workerID,

			ProjectID: projectID,
			QueueName: "default", Hostname: "host", Version: "1.0",

			Status: domain.WorkerStatusActive,
		}))
	}
	if _, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = NOW() - INTERVAL '1 hour' WHERE id = $1`, workerID); err != nil {
		require.Failf(t, "test failure",

			"age workers: %v", err)
	}

	jobB := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectB})
	executing := domain.RunStateRunning
	runB := testutil.BuildRun(jobB, &testutil.RunOpts{ID: new(testutil.ID("run-cross-tenant-stale-worker")), Status: &executing})
	runB.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx,
		runB))
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID:       testutil.ID("task-cross-tenant-stale-worker"),
		WorkerID: workerID,
		RunID:    runB.ID, ProjectID: projectB, Status: domain.WorkerTaskStatusAssigned,
	}))

	activeProjectA := []store.ActiveWorkerRef{{WorkerID: workerID, ProjectID: projectA}}
	lost, err := q.RecoverStaleWorkerTasksExceptRefs(ctx, time.Now().Add(-5*time.Minute), "stale worker heartbeat", activeProjectA)
	require.NoError(t, err)
	require.EqualValues(t, 1, lost.Tasks)

	gotRun, err := q.GetRun(ctx, runB.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		RunStateQueued,
		gotRun.
			Status)

	evicted, err := q.EvictStaleWorkersExceptRefs(ctx, time.Now().Add(-5*time.Minute), activeProjectA)
	require.NoError(t, err)
	require.EqualValues(t, 1, evicted)

	workerA, err := q.GetWorkerScoped(ctx, scopedProject(projectA), workerID)
	require.NoError(t, err)
	require.Equal(t, domain.
		WorkerStatusActive,

		workerA.Status,
	)

	workerB, err := q.GetWorkerScoped(ctx, scopedProject(projectB), workerID)
	require.NoError(t, err)
	require.Equal(t, domain.
		WorkerStatusOffline,

		workerB.Status,
	)
}

func TestIntegration_DeepSecRecoverStaleWorkerTasks_SkipsFutureStreamLease(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	q := store.New(env.DB.Pool)
	projectID := testutil.ID("proj-stale-leased-recovery")
	workerID := "worker-stale-but-leased"
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: "org-stale-leased",
		Name:  "stale leased recovery",
	}))

	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	require.NoError(t, q.RegisterWorker(ctx, &domain.
		Worker{
		ID: workerID,

		ProjectID: projectID,
		QueueName: "default", Hostname: "host", Version: "1.0",

		Status: domain.WorkerStatusActive,

		StreamLeaseExpiresAt: new(time.Now().Add(5 * time.Minute)),
	}))

	if _, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = NOW() - INTERVAL '1 hour' WHERE id = $1`, workerID); err != nil {
		require.Failf(t, "test failure",

			"age worker: %v", err)
	}
	executing := domain.RunStateRunning
	run := testutil.BuildRun(job, &testutil.RunOpts{ID: new(testutil.ID("run-stale-leased-recovery")), Status: &executing})
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx,
		run))
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID:       testutil.ID("task-stale-leased-recovery"),
		WorkerID: workerID,
		RunID:    run.ID, ProjectID: projectID,

		Status: domain.WorkerTaskStatusAssigned,
	}))

	lost, err := q.RecoverStaleWorkerTasks(ctx, time.Now().Add(-5*time.Minute), "stale worker heartbeat")
	require.NoError(t, err)
	require.EqualValues(t, 0, lost.Tasks)

	evicted, err := q.EvictStaleWorkers(ctx, time.Now().Add(-5*time.Minute))
	require.NoError(t, err)
	require.EqualValues(t, 0, evicted)

	task, err := q.GetWorkerTask(ctx, testutil.ID("task-stale-leased-recovery"))
	require.NoError(t, err)
	require.Equal(t, domain.
		WorkerTaskStatusAssigned,

		task.
			Status)
}

func TestIntegration_DeepSecDeleteStaleOfflineWorkers_DoesNotReserveIDsForever(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)

	q := store.New(env.DB.Pool)
	_, err := env.DB.Pool.Exec(ctx, `
		INSERT INTO workers (id, project_id, queue_name, hostname, version, status, last_seen_at, registered_at)
		VALUES
			('offline-old', $1, 'default', 'host', '1.0', 'offline', NOW() - INTERVAL '48 hours', NOW() - INTERVAL '48 hours'),
			('offline-open', $1, 'default', 'host', '1.0', 'offline', NOW() - INTERVAL '48 hours', NOW() - INTERVAL '48 hours'),
			('offline-fresh', $1, 'default', 'host', '1.0', 'offline', NOW(), NOW())
	`, testutil.ID("proj-a"))
	require.NoError(t, err)

	if _, err := env.DB.Pool.Exec(ctx, `
		INSERT INTO worker_tasks (id, worker_id, run_id, project_id, status, assigned_at)
		VALUES ($1, 'offline-open', $2, $3, 'assigned', NOW() - INTERVAL '48 hours')
	`, testutil.ID("task-open-delete-guard"), testutil.ID("missing-run"), testutil.ID("proj-a")); err != nil {
		require.Failf(t, "test failure",

			"insert open task: %v", err)
	}

	deleted, err := q.DeleteStaleOfflineWorkers(ctx, time.Now().Add(-24*time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 1, deleted)

	var remaining int
	require.NoError(t, env.
		DB.
		Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM workers WHERE id IN ('offline-old', 'offline-open', 'offline-fresh')`,
	).Scan(
		&remaining,
	))
	require.Equal(t, 2, remaining)
}

// A pipeline step's retry override is stored on the run, so a lost worker spends
// that budget and not the job's.
func TestRecoverStaleWorkerTasksSpendsTheRunsAttemptBudget(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)
	q := store.New(env.DB.Pool)

	for name, tc := range map[string]struct {
		jobAttempts, runAttempts int
		retryPolicy              *domain.RetryPolicy
		want                     domain.RunStateName
	}{
		"the run allows more than its job":  {jobAttempts: 1, runAttempts: 3, want: domain.RunStateQueued},
		"the run allows fewer than its job": {jobAttempts: 3, runAttempts: 1, want: domain.RunStateRunning},
		"RUNS-106 a window is the reaper's": {jobAttempts: 3, runAttempts: 3, retryPolicy: &domain.RetryPolicy{WindowCron: "* 2 * * *"}, want: domain.RunStateRunning},
		"RUNS-107 a limit is the reaper's":  {jobAttempts: 3, runAttempts: 3, retryPolicy: &domain.RetryPolicy{GiveUpAfterSecs: 60}, want: domain.RunStateRunning},
	} {
		t.Run(name, func(t *testing.T) {
			projectID := testutil.ID("proj-" + name)
			workerID := "worker-" + name
			require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-budget", Name: name}))
			job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
			_, err := env.DB.Pool.Exec(ctx, `UPDATE jobs SET max_attempts = $2, retry_policy = $3 WHERE id = $1`, job.ID, tc.jobAttempts, tc.retryPolicy)
			require.NoError(t, err)
			require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{
				ID: workerID, ProjectID: projectID, QueueName: "default", Hostname: "host", Version: "1.0",
				Status: domain.WorkerStatusActive,
			}))
			_, err = env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = now() - interval '1 hour' WHERE id = $1`, workerID)
			require.NoError(t, err)
			running := domain.RunStateRunning
			run := testutil.BuildRun(job, &testutil.RunOpts{Status: &running})
			run.ExecutionMode = domain.ExecutionModeWorker
			run.MaxAttemptsOverride = tc.runAttempts
			require.NoError(t, q.CreateRun(ctx, run))
			require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
				ID: testutil.ID("task-" + name), WorkerID: workerID, RunID: run.ID, ProjectID: projectID,
				Status: domain.WorkerTaskStatusAssigned,
			}))

			_, err = q.RecoverStaleWorkerTasks(ctx, time.Now().Add(-5*time.Minute), "stale worker heartbeat")
			require.NoError(t, err)

			got, err := q.GetRun(ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got.Status)
			assert.Equal(t, tc.want == domain.RunStateQueued, got.RetryingSince != nil, "RUNS-107 a requeued run knows when its retries began")
		})
	}
}
