//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
)

// newLockOrderAPI is an API under the application role with a pipeline engine and
// the limits of limitsJSON.
func newLockOrderAPI(t *testing.T, limitsJSON string) appRoleAPI {
	t.Helper()
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	cfg, err := pgxpool.ParseConfig(db.ConnStr)
	require.NoError(t, err)
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE strait_app`)
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	limits, err := usage.ParseLimits(limitsJSON)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: db.Pool, Limits: limits})
	require.NoError(t, err)

	scoped := store.NewScopedPool(pool, pool, false)
	st := store.NewWithContextRouting(scoped)
	runQueue := newTriggerLimitPgQueQueue(t, db)
	engine := pipelines.NewPipelineEngine(st, runQueue, slog.Default())
	srv := NewServer(ServerDeps{
		Config:           &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:            st,
		Queue:            runQueue,
		TxPool:           scoped,
		PipelineEngine:   engine,
		PipelineCallback: pipelines.NewStepCallback(st, engine, slog.Default()),
		ResourceLimit:    svc,
	})
	closeOnCleanup(t, srv)
	withRunControls(t, srv)
	return appRoleAPI{db: db, admin: store.New(db.Pool), srv: srv}
}

// slowWrite creates a trigger that runs body for the rows matching when, until
// the test ends.
func (a appRoleAPI) slowWrite(t *testing.T, timing, table, when, body string) {
	t.Helper()
	ctx := context.Background()
	_, err := a.db.Pool.Exec(ctx, fmt.Sprintf(`
		CREATE FUNCTION lock_order_hold() RETURNS trigger LANGUAGE plpgsql
		AS $f$ BEGIN %s RETURN NEW; END $f$;
		CREATE TRIGGER lock_order_hold %s ON %s FOR EACH ROW WHEN (%s) EXECUTE FUNCTION lock_order_hold()`,
		body, timing, table, when))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := a.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS lock_order_hold() CASCADE`)
		require.NoError(t, err)
	})
}

const holdFor = `PERFORM pg_sleep(0.7);`

// overlap sends first, and second once first sleeps inside its transaction, so
// that the second runs while the first holds what it took so far.
func (a appRoleAPI) overlap(t *testing.T, first, second func() *httptest.ResponseRecorder) (one, two *httptest.ResponseRecorder) {
	t.Helper()
	logs := captureRunsLogs(t)
	wg := tasks.New(t)
	wg.Go(func() { one = first() })
	require.Eventually(t, func() bool {
		var sleeping int
		err := a.db.Pool.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event = 'PgSleep'`).Scan(&sleeping)
		return err == nil && sleeping > 0
	}, 10*time.Second, 5*time.Millisecond, "the first request never reached its hold")
	wg.Go(func() { two = second() })
	wg.Wait()
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	assert.NotContains(t, logs.String(), "40P01")
	assert.NotContains(t, logs.String(), "deadlock detected")
	return one, two
}

func (a appRoleAPI) sendJSON(t *testing.T, path, projectID string, body any) func() *httptest.ResponseRecorder {
	t.Helper()
	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	return func() *httptest.ResponseRecorder {
		return a.internal(http.MethodPost, path, projectID, string(encoded))
	}
}

func decodeReplays(t *testing.T, rec *httptest.ResponseRecorder) BulkReplayResponse {
	t.Helper()
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var answer BulkReplayResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer), rec.Body.String())
	return answer
}

// idsThat are the runs of the answer with the status, in its order.
func idsThat(answer BulkReplayResponse, status string) []string {
	return lo.FilterMap(answer.Results, func(result BulkReplayResult, _ int) (string, bool) {
		return result.RunID, result.Status == status
	})
}

func TestBulkDeadLetterReplaysTakeTheirRunsInOneOrder(t *testing.T) {
	ctx := context.Background()
	api := newLockOrderAPI(t, `{}`)
	projectID := testutil.ID("dlq-order")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-dlq-order", Name: "dlq"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	deadLetters := func(t *testing.T, n int) []string {
		t.Helper()
		dead := domain.RunStateDeadLetter
		ids := make([]string, 0, n)
		for range n {
			ids = append(ids, testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &dead}).ID)
		}
		return ids
	}
	replay := func(t *testing.T, ids ...string) func() *httptest.ResponseRecorder {
		t.Helper()
		return api.sendJSON(t, "/v2/runs/bulk-replay", projectID, map[string]any{"run_ids": ids, "from": "start"})
	}

	t.Run("DUR-344 replays of the same runs in opposite orders do not deadlock", func(t *testing.T) {
		ids := deadLetters(t, 2)
		a, b := ids[0], ids[1]
		api.slowWrite(t, "AFTER INSERT", "runs", "NEW.replay_of_run_id = '"+a+"'", holdFor)

		one, two := api.overlap(t, replay(t, a, b), replay(t, b, a))

		assert.Equal(t, []string{a, b}, idsThat(decodeReplays(t, one), "replayed"))
		assert.Equal(t, []string{b, a}, idsThat(decodeReplays(t, two), "skipped"), "the second names the replays of the first")
		assert.Equal(t, 2, api.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id = ANY($1::uuid[])`, ids))
	})

	t.Run("DUR-344 the answer keeps the order of the request", func(t *testing.T) {
		ids := deadLetters(t, 3)

		rec := replay(t, ids[2], ids[0], ids[1])()

		assert.Equal(t, []string{ids[2], ids[0], ids[1]}, idsThat(decodeReplays(t, rec), "replayed"))
	})

	// A replay takes locks of the whole project, a usage limit or a rate limit
	// bucket, between one run and the next.
	t.Run("DUR-345 replays that share some runs and a project lock do not deadlock", func(t *testing.T) {
		ids := deadLetters(t, 3)
		a, b, c := ids[0], ids[1], ids[2]
		api.slowWrite(t, "BEFORE INSERT", "runs", "NEW.replay_of_run_id IS NOT NULL",
			`PERFORM pg_advisory_xact_lock(424242); IF NEW.replay_of_run_id = '`+a+`' THEN `+holdFor+` END IF;`)

		one, two := api.overlap(t, replay(t, a, b), replay(t, b, c))

		assert.Equal(t, []string{a, b}, idsThat(decodeReplays(t, one), "replayed"))
		second := decodeReplays(t, two)
		assert.Equal(t, []string{c}, idsThat(second, "replayed"))
		assert.Equal(t, []string{b}, idsThat(second, "skipped"))
	})
}

func TestBulkMemberAssignsTakeTheMemberLockFirst(t *testing.T) {
	ctx := context.Background()
	api := newLockOrderAPI(t, `{"default":{"members":100}}`)
	projectID := testutil.ID("assign-order")
	_, err := api.db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'assign')`, projectID)
	require.NoError(t, err)
	require.NoError(t, api.admin.SeedProjectSystemRoles(ctx, projectID))
	var roleID string
	require.NoError(t, api.db.Pool.QueryRow(ctx,
		`SELECT id FROM project_roles WHERE project_id = $1 AND NOT '*' = ANY(permissions) ORDER BY name LIMIT 1`, projectID).Scan(&roleID))
	assign := func(t *testing.T, users ...string) func() *httptest.ResponseRecorder {
		t.Helper()
		items := make([]map[string]string, 0, len(users))
		for _, user := range users {
			items = append(items, map[string]string{"user_id": user, "role_id": roleID})
		}
		return api.sendJSON(t, "/v2/members/bulk-assign", projectID, map[string]any{"items": items})
	}
	require.Equal(t, http.StatusOK, assign(t, "held")().Code)

	t.Run("DUR-346 a member assigned again and a new member in opposite orders do not deadlock", func(t *testing.T) {
		api.slowWrite(t, "AFTER UPDATE", "project_member_roles", "NEW.user_id = 'held'", holdFor)

		one, two := api.overlap(t, assign(t, "held", "new-one"), assign(t, "new-two", "held"))

		for _, rec := range []*httptest.ResponseRecorder{one, two} {
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			assert.Equal(t, 2, strings.Count(rec.Body.String(), `"user_id":`), rec.Body.String())
			assert.NotContains(t, rec.Body.String(), `"error"`)
		}
	})
}

func TestBatchCreateTakesItsLimitLocksBeforeItsFirstJob(t *testing.T) {
	ctx := context.Background()
	api := newLockOrderAPI(t, `{"default":{"jobs":100}}`)
	projectID := testutil.ID("jobs-lock")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-jobs-lock", Name: "jobs"}))
	batch := func(items ...string) func() *httptest.ResponseRecorder {
		return func() *httptest.ResponseRecorder {
			return api.internal(http.MethodPost, "/v2/jobs/bulk-create", projectID, `{"jobs":[`+strings.Join(items, ",")+`]}`)
		}
	}

	t.Run("DUR-347 a jobs limit does not deadlock two batches", func(t *testing.T) {
		api.slowWrite(t, "AFTER INSERT", "jobs", "NEW.slug = 'm-shared'", holdFor)

		one, two := api.overlap(t,
			batch(batchJobItem(projectID, "m-shared"), batchJobItem(projectID, "z-last")),
			batch(batchJobItem(projectID, "a-first"), batchJobItem(projectID, "m-shared")))

		require.Equal(t, http.StatusOK, one.Code, one.Body.String())
		assert.Len(t, decodeBatch(t, one).Created, 2, one.Body.String())
		require.Equal(t, http.StatusOK, two.Code, two.Body.String())
		second := decodeBatch(t, two)
		assert.Len(t, second.Created, 1, two.Body.String())
		require.Len(t, second.Errors, 1, two.Body.String())
		assert.Contains(t, second.Errors[0].Message, "already exists")
	})
}

func TestBulkPipelineReplaysTakeEveryRunLimitInOneOrder(t *testing.T) {
	ctx := context.Background()
	api := newLockOrderAPI(t, `{}`)
	projectID := testutil.ID("wf-replay-order")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-wf-replay-order", Name: "wf"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	jobStep := `{"step_ref":"work","step_type":"job","job_id":"` + job.ID + `"}`

	create := func(t *testing.T, slug, step string) string {
		t.Helper()
		rec := api.internal(http.MethodPost, "/v2/pipelines", projectID, `{"project_id":"`+projectID+
			`","name":"`+slug+`","slug":"`+slug+`","max_concurrent_runs":50,"steps":[`+step+`]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		return jsonField(t, rec.Body.String(), "id")
	}
	trigger := func(pipelineID string) func() *httptest.ResponseRecorder {
		return func() *httptest.ResponseRecorder {
			return api.internal(http.MethodPost, "/v2/pipelines/"+pipelineID+"/trigger", projectID, `{"project_id":"`+projectID+`"}`)
		}
	}
	canceledRun := func(t *testing.T, pipelineID string) string {
		t.Helper()
		rec := trigger(pipelineID)()
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		runID := jsonField(t, rec.Body.String(), "id")
		rec = api.internal(http.MethodPost, "/v2/runs/"+runID+"/cancel", projectID, "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		return runID
	}
	replay := func(t *testing.T, ids ...string) func() *httptest.ResponseRecorder {
		t.Helper()
		return api.sendJSON(t, "/v2/runs/bulk-replay", projectID, map[string]any{"run_ids": ids, "from": "start"})
	}
	replayed := func(t *testing.T, rec *httptest.ResponseRecorder, n int) {
		t.Helper()
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var answer BulkReplayResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
		assert.Equal(t, n, answer.Replayed, rec.Body.String())
	}

	// Created in this order, so the ids sort child, other, parent: a child is
	// older than the parent that names it.
	child := create(t, "order-child", jobStep)
	other := create(t, "order-other", jobStep)
	parent := create(t, "order-parent", `{"step_ref":"sub","step_type":"sub_pipeline","sub_pipeline_id":"`+child+`"}`)
	childRun, otherRun, parentRun := canceledRun(t, child), canceledRun(t, other), canceledRun(t, parent)

	t.Run("DUR-348 replays do not deadlock on the run limit of a sub-pipeline", func(t *testing.T) {
		api.slowWrite(t, "AFTER INSERT", "runs", "NEW.kind = 'pipeline' AND NEW.definition_id = '"+other+"'", holdFor)

		one, two := api.overlap(t, replay(t, otherRun, parentRun), replay(t, childRun, otherRun))

		replayed(t, one, 2)
		replayed(t, two, 2)
	})

	t.Run("DUR-349 a replay and a start of the parent take parent and child in one order", func(t *testing.T) {
		api.slowWrite(t, "AFTER INSERT", "runs", "NEW.kind = 'pipeline' AND NEW.definition_id = '"+parent+"'", holdFor)

		one, two := api.overlap(t, trigger(parent), replay(t, childRun, parentRun))

		require.Equal(t, http.StatusCreated, one.Code, one.Body.String())
		replayed(t, two, 2)
	})
}
