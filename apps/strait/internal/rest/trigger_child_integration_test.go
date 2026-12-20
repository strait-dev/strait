//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func TestChildRunAdmission(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: appRoleScopedPool(t, db),
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-child-runs", Name: "child runs"}))
	parentJob := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	childJob := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})

	newParent := func(t *testing.T) *domain.JobRun {
		t.Helper()
		return testutil.MustCreateRun(t, ctx, st, parentJob, &testutil.RunOpts{Status: testutil.Ptr(domain.RunStateRunning)})
	}
	// seed gives the parent n runs that ended, spawned or, when continued,
	// continued from it.
	seed := func(t *testing.T, parentID string, continued bool, n int) {
		t.Helper()
		wg := tasks.New(t)
		for worker := range 8 {
			wg.Go(func() {
				for i := worker; i < n; i += 8 {
					run := testutil.BuildRun(childJob, &testutil.RunOpts{Status: testutil.Ptr(domain.RunStateCompleted)})
					if continued {
						run.ContinuationOf = parentID
					} else {
						run.ParentRunID = parentID
					}
					assert.NoError(t, st.CreateRun(ctx, run))
				}
			})
		}
		wg.Wait()
	}
	count := func(t *testing.T, query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, db.Pool.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}
	spawn := func(parent *domain.JobRun, slug string, await bool) error {
		attemptCtx := context.WithValue(ctx, ctxRunAttemptKey, parent.Attempt)
		_, err := srv.handleSDKSpawn(attemptCtx, &SDKSpawnInput{RunID: parent.ID, Body: SDKSpawnRequest{
			JobSlug: slug, ProjectID: projectID, AwaitCompletion: await, Payload: json.RawMessage(`{}`),
		}})
		return err
	}
	status := func(t *testing.T, err error) int {
		t.Helper()
		require.Error(t, err)
		return answerOf(err).status
	}

	t.Run("SEC-080 concurrent spawns cannot pass the child cap", func(t *testing.T) {
		parent := newParent(t)
		seed(t, parent.ID, false, domain.DefaultMaxChildRuns-2)
		seed(t, parent.ID, true, 1)

		wg := tasks.New(t)
		errs := make([]error, 8)
		for i := range errs {
			wg.Go(func() { errs[i] = spawn(parent, childJob.Slug, false) })
		}
		wg.Wait()

		created := 0
		for _, err := range errs {
			if err == nil {
				created++
				continue
			}
			assert.Equal(t, http.StatusConflict, status(t, err), "%v", err)
		}
		assert.Equal(t, 1, created)
		assert.Equal(t, domain.DefaultMaxChildRuns, count(t,
			`SELECT count(*) FROM runs WHERE parent_run_id = $1 OR continued_from_run_id = $1`, parent.ID))

		foreign, err := store.NewProjectScope(testutil.ID("project-foreign"))
		require.NoError(t, err)
		seen, err := st.CountChildRunsForUpdate(ctx, foreign, parent.ID)
		require.NoError(t, err)
		assert.Zero(t, seen, "another project cannot count the parent's runs")
	})

	t.Run("SEC-080 a spawn refused at the cap leaves an awaiting parent running", func(t *testing.T) {
		parent := newParent(t)
		seed(t, parent.ID, false, domain.DefaultMaxChildRuns)

		assert.Equal(t, http.StatusConflict, status(t, spawn(parent, childJob.Slug, true)))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'running'`, parent.ID))
	})

	t.Run("SEC-080 a spawned run passes the job rate limit like a trigger", func(t *testing.T) {
		limited := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
		_, err := db.Pool.Exec(ctx, `UPDATE jobs SET rate_limit_max = 1, rate_limit_window_secs = 600 WHERE id = $1`, limited.ID)
		require.NoError(t, err)
		parent := newParent(t)

		require.NoError(t, spawn(parent, limited.Slug, false))
		assert.Equal(t, http.StatusTooManyRequests, status(t, spawn(parent, limited.Slug, true)))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, limited.ID))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'running'`, parent.ID))
		assert.Equal(t, 1, count(t, `SELECT lineage_depth FROM runs WHERE definition_id = $1`, limited.ID))
	})

	t.Run("SEC-080 the project settings set the child cap and the depth", func(t *testing.T) {
		bounded := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
		require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: bounded, OrgID: "org-child-runs", Name: "bounded runs"}))
		job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &bounded})
		parent := testutil.MustCreateRun(t, ctx, st, job, &testutil.RunOpts{Status: testutil.Ptr(domain.RunStateRunning)})
		spawnFrom := func(run *domain.JobRun) error {
			attemptCtx := context.WithValue(ctx, ctxRunAttemptKey, run.Attempt)
			_, err := srv.handleSDKSpawn(attemptCtx, &SDKSpawnInput{RunID: run.ID, Body: SDKSpawnRequest{
				JobSlug: job.Slug, ProjectID: bounded, Payload: json.RawMessage(`{}`),
			}})
			return err
		}
		change := func(body UpdateProjectSettingsRequest) (*UpdateProjectSettingsOutput, error) {
			caller := context.WithValue(ctx, ctxProjectIDKey, bounded)
			caller = context.WithValue(caller, ctxActorTypeKey, "api_key")
			caller = context.WithValue(caller, ctxScopesKey, []string{domain.PermissionAll})
			return srv.handleUpdateProjectSettings(caller, &UpdateProjectSettingsInput{Body: body})
		}
		reason := func(t *testing.T, err error) []string {
			t.Helper()
			var refusal *typedAPIError
			require.ErrorAs(t, err, &refusal)
			return refusal.apiError.Details
		}
		// The first spawn caches the project as one that has changed nothing.
		require.NoError(t, spawnFrom(parent))

		out, err := change(UpdateProjectSettingsRequest{MaxChildRuns: testutil.Ptr(2), MaxLineageDepth: testutil.Ptr(1)})
		require.NoError(t, err)
		assert.Equal(t, 2, out.Body.MaxChildRuns)
		assert.Equal(t, 1, out.Body.MaxLineageDepth)
		assert.Equal(t, domain.DefaultWorkflowMaxSteps, out.Body.WorkflowMaxSteps, "a limit nobody set has its default")

		out, err = change(UpdateProjectSettingsRequest{WorkflowMaxSteps: testutil.Ptr(7), WorkflowMaxBranches: testutil.Ptr(8), WorkflowCleanupTimeoutSecs: testutil.Ptr(90)})
		require.NoError(t, err)
		assert.Equal(t, []int{7, 8, 90, 2}, []int{out.Body.WorkflowMaxSteps, out.Body.WorkflowMaxBranches, out.Body.WorkflowCleanupTimeoutSecs, out.Body.MaxChildRuns})

		require.NoError(t, spawnFrom(parent))
		over := spawnFrom(parent)
		assert.Equal(t, http.StatusConflict, status(t, over))
		assert.Equal(t, []string{"reason=child_limit"}, reason(t, over))

		var childID string
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT id FROM runs WHERE parent_run_id = $1 LIMIT 1`, parent.ID).Scan(&childID))
		child, err := st.GetRun(ctx, childID)
		require.NoError(t, err)
		tooDeep := spawnFrom(child)
		assert.Equal(t, http.StatusBadRequest, status(t, tooDeep))
		assert.Equal(t, []string{"reason=depth_limit"}, reason(t, tooDeep))

		for name, body := range map[string]UpdateProjectSettingsRequest{
			"max_child_runs below 1":    {MaxChildRuns: testutil.Ptr(0)},
			"max_child_runs over 10000": {MaxChildRuns: testutil.Ptr(10001)},
			"max_lineage_depth below 1": {MaxLineageDepth: testutil.Ptr(0)},
			"max_lineage_depth over 50": {MaxLineageDepth: testutil.Ptr(51)},

			"workflow_max_steps below 1":              {WorkflowMaxSteps: testutil.Ptr(0)},
			"workflow_max_steps over 10000":           {WorkflowMaxSteps: testutil.Ptr(10001)},
			"workflow_max_branches below 1":           {WorkflowMaxBranches: testutil.Ptr(0)},
			"workflow_max_branches over 1000":         {WorkflowMaxBranches: testutil.Ptr(1001)},
			"workflow_cleanup_timeout_secs below 60":  {WorkflowCleanupTimeoutSecs: testutil.Ptr(59)},
			"workflow_cleanup_timeout_secs over 3600": {WorkflowCleanupTimeoutSecs: testutil.Ptr(3601)},
		} {
			_, err := change(body)
			require.Error(t, err, name)
			assert.Equal(t, http.StatusBadRequest, status(t, err), name)
		}
		_, err = change(UpdateProjectSettingsRequest{MaxChildRuns: testutil.Ptr(10000), MaxLineageDepth: testutil.Ptr(50)})
		require.NoError(t, err, "the bounds themselves are accepted")
		require.NoError(t, spawnFrom(parent))
		require.NoError(t, st.UpdateRunStatus(ctx, child.ID, domain.RunStateQueued, domain.RunStateRunning,
			map[string]any{"started_at": time.Now().UTC()}))
		require.NoError(t, spawnFrom(child), "the child may spawn once the project allows its depth")
	})
}

type childWaitFixture struct {
	srv       *Server
	st        *store.Queries
	db        *testutil.TestDB
	projectID string
	parentJob *domain.Job
	childJob  *domain.Job
}

// newChildWaitFixture serves over pool, which is db.Pool unless the test needs
// the server's connections to itself.
func newChildWaitFixture(t *testing.T, db *testutil.TestDB, pool *pgxpool.Pool) childWaitFixture {
	t.Helper()
	ctx := context.Background()
	st := store.NewWithContextRouting(pool)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: pool,
	})
	closeOnCleanup(t, srv)
	withRunControls(t, srv)
	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-child-waits", Name: "child waits"}))
	return childWaitFixture{
		srv: srv, st: st, db: db, projectID: projectID,
		parentJob: testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID}),
		childJob:  testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID}),
	}
}

func (f childWaitFixture) runningParent(t *testing.T) *domain.JobRun {
	t.Helper()
	return testutil.MustCreateRun(t, context.Background(), f.st, f.parentJob,
		&testutil.RunOpts{Status: testutil.Ptr(domain.RunStateRunning)})
}

// spawnAwaited spawns a child the parent waits for and returns it.
func (f childWaitFixture) spawnAwaited(t *testing.T, parent *domain.JobRun) *domain.JobRun {
	t.Helper()
	require.NoError(t, f.spawn(parent, true))
	var childID string
	require.NoError(t, f.db.Pool.QueryRow(context.Background(),
		`SELECT id FROM runs WHERE parent_run_id = $1 ORDER BY created_at DESC, id DESC LIMIT 1`, parent.ID).Scan(&childID))
	child, err := f.st.GetRun(context.Background(), childID)
	require.NoError(t, err)
	return child
}

func (f childWaitFixture) spawn(parent *domain.JobRun, await bool) error {
	ctx := context.WithValue(context.Background(), ctxRunAttemptKey, parent.Attempt)
	_, err := f.srv.handleSDKSpawn(ctx, &SDKSpawnInput{RunID: parent.ID, Body: SDKSpawnRequest{
		JobSlug: f.childJob.Slug, ProjectID: f.projectID, AwaitCompletion: await, Payload: json.RawMessage(`{}`),
	}})
	return err
}

func (f childWaitFixture) complete(run *domain.JobRun) error {
	ctx := context.WithValue(context.Background(), ctxRunAttemptKey, run.Attempt)
	ctx = context.WithValue(ctx, ctxProjectIDKey, run.ProjectID)
	_, err := f.srv.handleSDKComplete(ctx, &SDKCompleteInput{RunID: run.ID})
	return err
}

func (f childWaitFixture) status(t *testing.T, runID string) domain.RunStateName {
	t.Helper()
	run, err := f.st.GetRun(context.Background(), runID)
	require.NoError(t, err)
	return run.Status
}

// SDK-092: a run that spawns a child and waits for it continues when the child
// ends.
func TestAwaitedSpawn(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))
	f := newChildWaitFixture(t, db, db.Pool)

	t.Run("SDK-092 canceling the child continues the parent", func(t *testing.T) {
		parent := f.runningParent(t)
		child := f.spawnAwaited(t, parent)
		require.Equal(t, domain.RunStateWaiting, f.status(t, parent.ID))

		caller := context.WithValue(ctx, ctxProjectIDKey, f.projectID)
		caller = context.WithValue(caller, ctxActorTypeKey, "api_key")
		caller = context.WithValue(caller, ctxScopesKey, []string{domain.PermissionAll})
		_, err := f.srv.handleCancelRun(caller, &CancelRunInput{RunID: child.ID})
		require.NoError(t, err)

		assert.Equal(t, domain.RunStateCanceled, f.status(t, child.ID))
		assert.Equal(t, domain.RunStateQueued, f.status(t, parent.ID))
	})

	t.Run("SDK-092 awaited spawns and child completions of one parent do not deadlock", func(t *testing.T) {
		parent := f.runningParent(t)
		// This child never ends, so the parent waits throughout.
		f.spawnAwaited(t, parent)
		parent, err := f.st.GetRun(ctx, parent.ID)
		require.NoError(t, err)
		kids := make([]*domain.JobRun, 24)
		for i := range kids {
			kids[i] = testutil.MustCreateRun(t, ctx, f.st, f.childJob, &testutil.RunOpts{
				Status: testutil.Ptr(domain.RunStateRunning), ParentRunID: &parent.ID,
			})
			testutil.MustAwaitChild(t, ctx, f.st, parent, kids[i].ID)
		}

		wg := tasks.New(t)
		errs := make([]error, 2*len(kids))
		for i, kid := range kids {
			wg.Go(func() { errs[2*i] = f.complete(kid) })
			wg.Go(func() { errs[2*i+1] = f.spawn(parent, true) })
		}
		wg.Wait()

		require.NoError(t, errors.Join(errs...))
		var recorded, open int
		require.NoError(t, db.Pool.QueryRow(ctx, `
			SELECT (SELECT remaining_children FROM run_child_waits WHERE run_id = $1),
			       (SELECT count(*) FROM run_waits WHERE job_run_id = $1 AND status = 'waiting')`,
			parent.ID).Scan(&recorded, &open))
		assert.Equal(t, 1+len(kids), open)
		assert.Equal(t, open, recorded)
		assert.Equal(t, domain.RunStateWaiting, f.status(t, parent.ID))
	})
}

// rowsReadPerChildEndLimit is how many run and event wait rows the end of one
// child may read: the child, read before and after the move, the move itself,
// and the child's own wait, which is read once to find the counter to lock first and once to close.
const rowsReadPerChildEndLimit = 11

// SDK-088: what the end of a child reads does not grow with the number of
// children the parent waits for.
func TestAwaitedSpawnRowsRead(t *testing.T) {
	const children = 10_000
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	// The server gets connections of its own, so that closing them makes every
	// backend report what it read.
	pool, err := pgxpool.New(ctx, db.ConnStr)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	f := newChildWaitFixture(t, db, pool)

	parent := f.runningParent(t)
	awaited := f.spawnAwaited(t, parent)
	require.NoError(t, f.st.UpdateRunStatus(ctx, awaited.ID, awaited.Status, domain.RunStateRunning, nil))
	rest := make([]*domain.JobRun, children-1)
	kids := append(make([]*domain.JobRun, 0, children), awaited)
	group := tasks.New(t)
	for part := range 8 {
		group.Go(func() {
			for i := part; i < len(rest); i += 8 {
				run := &domain.JobRun{
					ID: uuid.Must(uuid.NewV7()).String(), JobID: f.childJob.ID, ProjectID: f.projectID,
					Status: domain.RunStateRunning, ParentRunID: parent.ID, LineageDepth: 1, Attempt: 1,
				}
				if assert.NoError(t, f.st.CreateRun(ctx, run)) {
					rest[i] = run
				}
			}
		})
	}
	group.Wait()
	require.False(t, t.Failed())
	kids = append(kids, rest...)
	// The parent awaits every one of them.
	_, err = db.Pool.Exec(ctx, `
		INSERT INTO run_waits (id, event_key, project_id, source_type, job_run_id, status, timeout_secs, requested_at, expires_at)
		SELECT uuidv7(), $3 || id::text, project_id, 'job_run', $1, 'waiting', 3600, now(), now() + interval '1 hour'
		FROM runs WHERE parent_run_id = $1 AND id <> $2`,
		parent.ID, awaited.ID, domain.SpawnAwaitEventKeyPrefix)
	require.NoError(t, err)
	_, err = db.Pool.Exec(ctx, `UPDATE run_child_waits SET remaining_children = $2 WHERE run_id = $1`, parent.ID, children)
	require.NoError(t, err)
	// Other runs hold waits too. With one run holding every wait in the table, the
	// planner reads the whole table to find the waits of any run.
	_, err = db.Pool.Exec(ctx, `
		INSERT INTO run_waits (id, event_key, project_id, source_type, job_run_id, status, timeout_secs, requested_at, expires_at)
		SELECT uuidv7(), 'other-' || n, $1, 'job_run', uuidv7(), 'waiting', 3600, now(), now() + interval '1 hour'
		FROM generate_series(1, 2000) n`, f.projectID)
	require.NoError(t, err)
	_, err = db.Pool.Exec(ctx, `ANALYZE runs, run_waits`)
	require.NoError(t, err)

	read := func() (rows, updates int64) {
		require.NoError(t, db.Pool.QueryRow(ctx, `
			SELECT COALESCE(sum(seq_tup_read + COALESCE(idx_tup_fetch, 0)), 0),
			       COALESCE(sum(n_tup_upd) FILTER (WHERE relname = 'runs'), 0)
			FROM pg_stat_user_tables WHERE relname IN ('runs', 'run_waits')`).Scan(&rows, &updates))
		return rows, updates
	}
	// reported waits for the statistics of closed connections to arrive.
	reported := func(updates int64) int64 {
		var rows int64
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var seen int64
			rows, seen = read()
			assert.GreaterOrEqual(c, seen, updates)
		}, 30*time.Second, 100*time.Millisecond)
		return rows
	}
	// The connections that set the rows up read them too, and an idle one reports that up to 10 seconds later.
	pool.Reset()
	db.Pool.Reset()
	time.Sleep(2 * time.Second)
	rowsBefore, updatesBefore := read()

	start := time.Now()
	for _, kid := range kids {
		require.NoError(t, f.complete(kid))
	}
	elapsed := time.Since(start)
	assert.Equal(t, domain.RunStateQueued, f.status(t, parent.ID))
	pool.Close()
	rowsRead := reported(updatesBefore+children) - rowsBefore

	t.Logf("%d children: %d run and event wait rows read, %.1f per child end, %s", children, rowsRead,
		float64(rowsRead)/children, elapsed.Round(time.Second))
	assert.Less(t, rowsRead, int64(children*rowsReadPerChildEndLimit))
}

// SDK-092: a child spawned into another project resumes its parent when the
// child's handler reports its end.
func TestAwaitedSpawnAcrossProjects(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))
	f := newChildWaitFixture(t, db, db.Pool)
	other := newChildWaitFixture(t, db, db.Pool)
	const rawKey = "strait_cross_project_spawn_key"
	require.NoError(t, f.st.CreateAPIKey(ctx, &domain.APIKey{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: other.projectID, Name: "spawn target",
		KeyHash: hashAPIKey(rawKey), KeyPrefix: "strait_cross", Scopes: []string{domain.PermissionJobsTrigger},
	}))

	call := func(runID, route, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		publicidtest.Customer(f.srv).ServeHTTP(w, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/"+runID+"/"+route, runID, body))
		return w
	}
	parent := f.runningParent(t)
	spawned := call(parent.ID, "spawn", `{"job_slug":"`+other.childJob.Slug+`","project_id":"`+other.projectID+
		`","target_api_key":"`+rawKey+`","payload":{},"await_completion":true}`)
	require.Equal(t, http.StatusCreated, spawned.Code, spawned.Body.String())
	var child struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(spawned.Body.Bytes(), &child))
	require.NoError(t, f.st.UpdateRunStatus(ctx, child.ID, domain.RunStateQueued, domain.RunStateRunning, nil))

	done := call(child.ID, "complete", `{}`)

	require.Equal(t, http.StatusOK, done.Code, done.Body.String())
	assert.Equal(t, domain.RunStateQueued, f.status(t, parent.ID))
}
