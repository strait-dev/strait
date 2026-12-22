//go:build integration

package store_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// countedRun is what the plain counts read of one run: the state of every row, with no index_state
// and no slot.
type countedRun struct {
	id, project, org, environment, job string
	state                              domain.RunStateName
	created                            time.Time
}

func readCountedRuns(t *testing.T, ctx context.Context) []countedRun {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, `
		SELECT r.id, r.project_id, org_ref_of(p.org_id), COALESCE(r.environment_id::text, ''), r.definition_id, r.state, r.created_at
		FROM runs r JOIN projects p ON p.id = r.project_id`)
	require.NoError(t, err)
	defer rows.Close()
	var runs []countedRun
	for rows.Next() {
		var run countedRun
		require.NoError(t, rows.Scan(&run.id, &run.project, &run.org, &run.environment, &run.job, &run.state, &run.created))
		runs = append(runs, run)
	}
	require.NoError(t, rows.Err())
	return runs
}

// requireCountsMatchStates compares every count of queued or running runs, and the lists of running
// ones, with a plain count of the rows by state.
func requireCountsMatchStates(t *testing.T, ctx context.Context) {
	t.Helper()
	all := readCountedRuns(t, ctx)
	count := func(keep func(countedRun) bool, states ...domain.RunStateName) int {
		return lo.CountBy(all, func(r countedRun) bool { return keep(r) && slices.Contains(states, r.state) })
	}
	everyRun := func(countedRun) bool { return true }
	const queued, running, scheduled = domain.RunStateQueued, domain.RunStateRunning, domain.RunStateScheduled
	app, platform := mustStore(t), superuserStore(t)

	byProject := lo.GroupBy(all, func(r countedRun) string { return r.project })
	projects := lo.Keys(byProject)
	perProject, err := platform.CountRunsByProjects(ctx, leaderScope, projects)
	require.NoError(t, err)
	for _, project := range projects {
		ofProject := func(r countedRun) bool { return r.project == project }
		waiting, executing, err := app.CountProjectAdmissionRuns(ctx, project)
		require.NoError(t, err)
		assert.Equal(t, count(ofProject, queued, scheduled), waiting, "admission: not started")
		assert.Equal(t, count(ofProject, running), executing, "admission: running")

		for _, limit := range []int{1, waiting - 1, waiting, waiting + 1, 1000} {
			queuedUpTo, runningToo, err := app.CountProjectAdmissionRunsUpTo(ctx, project, limit)
			require.NoError(t, err)
			assert.Equal(t, min(limit, waiting), queuedUpTo, "admission up to %d: not started", limit)
			assert.Equal(t, executing, runningToo, "admission up to %d: running", limit)
		}

		notStarted, err := app.CountProjectQueuedRuns(ctx, project)
		require.NoError(t, err)
		assert.Equal(t, waiting, notStarted)
		active, err := app.CountProjectActiveRuns(ctx, project)
		require.NoError(t, err)
		assert.Equal(t, executing, active)
		assert.Equal(t, store.ProjectRunCounts{Queued: waiting, Executing: executing}, perProject[project])

		depth, err := clickhouse.NewPgHealthAdapter(testDB.Pool).QueueDepth(ctx, project)
		require.NoError(t, err)
		assert.EqualValues(t, count(ofProject, queued), depth)

		environments := lo.Uniq(lo.Map(byProject[project], func(r countedRun, _ int) string { return r.environment }))
		scopes := []store.TenantScope{scopedProject(project)}
		for _, environment := range lo.Compact(environments) {
			scopes = append(scopes, scopedProjectEnvironment(t, project, environment))
		}
		for i, scope := range scopes {
			inScope := ofProject
			if i > 0 {
				environment := lo.Compact(environments)[i-1]
				inScope = func(r countedRun) bool { return ofProject(r) && r.environment == environment }
			}
			stats, err := app.GetQueueStatsScoped(ctx, scope)
			require.NoError(t, err)
			assert.Equal(t, store.QueueStats{
				Queued: count(inScope, queued), Running: count(inScope, running), Scheduled: count(inScope, scheduled),
			}, *stats)
			requireListsMatchStates(t, ctx, app, scope, lo.Filter(all, func(r countedRun, _ int) bool { return inScope(r) }))
		}
	}

	stats, err := platform.QueueStats(ctx)
	require.NoError(t, err)
	assert.Equal(t, store.QueueStats{
		Queued: count(everyRun, queued), Running: count(everyRun, running), Scheduled: count(everyRun, scheduled),
	}, *stats)
	for _, limit := range []int{1, 1000} {
		upTo, err := platform.QueuedRunsUpTo(ctx, int64(limit))
		require.NoError(t, err)
		assert.EqualValues(t, min(limit, count(everyRun, queued)), upTo)
	}

	byOrg := lo.GroupBy(all, func(r countedRun) string { return r.org })
	orgs := lo.Keys(byOrg)
	perOrg, err := platform.BulkCountExecutingRunsByOrg(ctx, orgs)
	require.NoError(t, err)
	var withRunning []string
	for _, org := range orgs {
		want := count(func(r countedRun) bool { return r.org == org }, running)
		got, err := platform.CountExecutingRunsByOrg(ctx, org)
		require.NoError(t, err)
		assert.Equal(t, want, got)
		assert.Equal(t, want, perOrg[org])
		if want > 0 {
			withRunning = append(withRunning, org)
		}
	}
	listed, err := platform.ListOrgsWithExecutingRuns(ctx)
	require.NoError(t, err)
	assert.ElementsMatch(t, withRunning, listed)

	wantDepths := map[string]int{}
	for job := range lo.GroupBy(all, func(r countedRun) string { return r.job }) {
		if depth := count(func(r countedRun) bool { return r.job == job }, queued); depth > 0 {
			wantDepths[job] = depth
		}
	}
	depths, err := platform.ListQueueDepthByJob(ctx)
	require.NoError(t, err)
	assert.Equal(t, wantDepths, lo.SliceToMap(depths, func(d store.QueueJobDepth) (string, int) { return d.JobID, d.QueuedCount }))
}

// requireListsMatchStates pages the lists that name the running state two runs at a time.
func requireListsMatchStates(t *testing.T, ctx context.Context, q *store.Queries, scope store.TenantScope, runs []countedRun) {
	t.Helper()
	slices.SortFunc(runs, func(a, b countedRun) int {
		if c := b.created.Compare(a.created); c != 0 {
			return c
		}
		return cmpIDs(b.id, a.id)
	})
	for _, states := range [][]domain.RunStateName{
		{domain.RunStateRunning},
		{domain.RunStateQueued},
		{domain.RunStateQueued, domain.RunStateRunning},
		{domain.RunStateRunning, domain.RunStateWaiting, domain.RunStateCompleted},
	} {
		want := lo.FilterMap(runs, func(r countedRun, _ int) (string, bool) { return r.id, slices.Contains(states, r.state) })
		got := []string{}
		for cursor := (*domain.PageCursor)(nil); ; {
			page, err := q.ListRunsByProjectScoped(ctx, scope, store.RunListFilter{Statuses: states, Limit: 2, Cursor: cursor})
			require.NoError(t, err)
			got = append(got, lo.Map(page, func(r domain.JobRun, _ int) string { return r.ID })...)
			if len(page) < 2 || len(got) > len(runs) {
				break
			}
			last := page[len(page)-1]
			cursor = &domain.PageCursor{CreatedAt: last.CreatedAt, ID: last.ID}
		}
		assert.Equal(t, want, got, "the list of %v", states)
	}
}

func cmpIDs(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// seedRunsInEveryState creates two jobs in project, one in its own environment, each with a run in
// every state and more than one queued and running, in both execution modes.
func seedRunsInEveryState(t *testing.T, ctx context.Context, org string) (project string, running []*domain.JobRun) {
	t.Helper()
	q := superuserStore(t)
	project = newID()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: org, Name: "run-counts-" + project}))
	environment := &domain.Environment{Name: "run-counts", Slug: "run-counts-" + project}
	require.NoError(t, q.CreateEnvironment(ctx, scopedProject(project), environment))
	for _, environmentID := range []string{"", environment.ID} {
		job := baseJob(newID(), project)
		job.EnvironmentID = environmentID
		job.QueueDepthAlertThreshold = new(1)
		require.NoError(t, q.CreateJob(ctx, job))
		for _, mode := range []domain.ExecutionMode{domain.ExecutionModeHTTP, domain.ExecutionModeWorker} {
			for _, state := range []domain.RunStateName{domain.RunStateQueued, domain.RunStateQueued, domain.RunStateRunning} {
				run := baseRun(job, newID())
				run.ExecutionMode, run.Status = mode, state
				require.NoError(t, q.CreateRun(ctx, run))
				if state == domain.RunStateRunning {
					running = append(running, run)
				}
			}
		}
		for _, state := range domain.RunStates() {
			if state == domain.RunStateQueued || state == domain.RunStateRunning {
				continue
			}
			_, err := testDB.Pool.Exec(ctx, `
				INSERT INTO runs (id, project_id, environment_id, definition_id, state, failure_reason)
				SELECT $1, j.project_id, j.environment_id, j.id, $3::text,
				       CASE WHEN $3::text IN ('failed', 'dead_letter') THEN 'job_error' END
				FROM jobs j WHERE j.id = $2`, newID(), job.ID, string(state))
			require.NoError(t, err, state)
		}
	}
	return project, running
}

// Queued and running runs read the same index_state, so their counts come from the active runs and
// from the slots. The project quotas and the usage limits compare with these counts, so one that is
// short admits more than the limit allows.
func TestRunCountsEqualAPlainCountByState(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := superuserStore(t)

	first, running := seedRunsInEveryState(t, ctx, "org-run-counts-a")
	_, others := seedRunsInEveryState(t, ctx, "org-run-counts-a")
	_, otherOrg := seedRunsInEveryState(t, ctx, "org-run-counts-b")
	require.Len(t, running, 4)

	t.Run("DB-152 over runs in every state", func(t *testing.T) {
		requireCountsMatchStates(t, ctx)
	})

	t.Run("DB-153 after running runs finish, fail, wait and are canceled", func(t *testing.T) {
		now := time.Now()
		require.NoError(t, q.UpdateRunStatus(ctx, running[0].ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": now}))
		requireCountsMatchStates(t, ctx)
		require.NoError(t, q.UpdateRunStatus(ctx, running[1].ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
		requireCountsMatchStates(t, ctx)
		canceled, err := q.BulkCancelRuns(ctx, []string{running[2].ID}, now, "test")
		require.NoError(t, err)
		require.Len(t, canceled, 1)
		requireCountsMatchStates(t, ctx)
		require.NoError(t, q.UpdateRunStatus(ctx, others[0].ID, domain.RunStateRunning, domain.RunStateQueued, nil))
		requireCountsMatchStates(t, ctx)
	})

	t.Run("DB-154 after a worker that held runs is lost", func(t *testing.T) {
		const worker = "worker-run-counts"
		require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{
			ID: worker, ProjectID: first, QueueName: "default", Hostname: "host", Version: "1.0",
			Status: domain.WorkerStatusActive,
		}))
		lostRun := running[3]
		require.Equal(t, domain.ExecutionModeWorker, lostRun.ExecutionMode)
		require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
			ID: testutil.ID("task-run-counts"), WorkerID: worker, RunID: lostRun.ID, ProjectID: first,
			Status: domain.WorkerTaskStatusAssigned,
		}))
		lost, err := q.RequeueOpenWorkerTasks(ctx, worker, first, "worker disconnected")
		require.NoError(t, err)
		require.EqualValues(t, 1, lost.Tasks)
		requireCountsMatchStates(t, ctx)
	})

	t.Run("DB-155 a slot that outlived its run counts nothing", func(t *testing.T) {
		for _, state := range []string{"completed", "queued"} {
			run := otherOrg[0]
			otherOrg = otherOrg[1:]
			_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET state = $2 WHERE id = $1`, run.ID, state)
			require.NoError(t, err)
			var slots int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM run_slots WHERE run_id = $1`, run.ID).Scan(&slots))
			require.Equal(t, 1, slots, "the slot of a run that is %s", state)
			requireCountsMatchStates(t, ctx)
		}
	})
}
