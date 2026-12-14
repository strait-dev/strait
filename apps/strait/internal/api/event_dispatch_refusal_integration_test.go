//go:build integration

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
)

// newDispatchAPI is the API as a deployment runs event dispatch: the application
// role under row level security, one request transaction per mutating request
// and a pipeline engine.
func newDispatchAPI(t *testing.T) appRoleAPI {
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
	})
	closeOnCleanup(t, srv)

	return appRoleAPI{db: db, admin: store.New(db.Pool), srv: srv}
}

// refuseRunsOf makes the database refuse every run of the job with the SQLSTATE
// condition, as a constraint would.
func (a appRoleAPI) refuseRunsOf(t *testing.T, jobID, condition string) {
	t.Helper()
	ctx := context.Background()
	_, err := a.db.Pool.Exec(ctx, fmt.Sprintf(`
		CREATE FUNCTION dispatch_refuse_run() RETURNS trigger LANGUAGE plpgsql
		AS 'BEGIN RAISE EXCEPTION USING ERRCODE = ''%s'', MESSAGE = ''no room''; END';
		CREATE TRIGGER dispatch_refuse_run BEFORE INSERT ON runs FOR EACH ROW
		WHEN (NEW.definition_id = '%s'::uuid) EXECUTE FUNCTION dispatch_refuse_run()`, condition, jobID))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := a.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS dispatch_refuse_run() CASCADE`)
		require.NoError(t, err)
	})
}

// subscribedSource creates an event source of the project with one subscription
// per target.
func (a appRoleAPI) subscribedSource(t *testing.T, projectID, name string, targets ...domain.EventSubscription) {
	t.Helper()
	ctx := context.Background()
	source := &domain.EventSource{ProjectID: projectID, Name: name, Enabled: true}
	require.NoError(t, a.admin.CreateEventSource(ctx, source))
	for _, target := range targets {
		target.SourceID, target.Enabled = source.ID, true
		require.NoError(t, a.admin.CreateEventSubscription(ctx, &target))
	}
}

func jobTarget(jobID string) domain.EventSubscription {
	return domain.EventSubscription{TargetType: "job", TargetID: jobID}
}

// dispatch sends one event over the router and decodes the dispatch answer.
func (a appRoleAPI) dispatch(t *testing.T, projectID, body string) (int, DispatchEventResponse) {
	t.Helper()
	rec := a.internal(http.MethodPost, "/v1/events/dispatch", projectID, body)
	var response DispatchEventResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response), rec.Body.String())
	t.Logf("dispatch: %d %s", rec.Code, rec.Body.String())
	return rec.Code, response
}

// TestEventDispatchKeepsTheEventWhenTheDatabaseRefusesATarget pins that the
// answer asking for a redelivery commits what the delivery did, whatever the
// database said about the target that failed.
func TestEventDispatchKeepsTheEventWhenTheDatabaseRefusesATarget(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)

	projectID := testutil.ID("dispatch-refusal")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-dispatch-refusal", Name: "dispatch"}))
	events := func(t *testing.T, dedupeKey string) int {
		t.Helper()
		return api.count(t, `SELECT count(*) FROM events WHERE project_id = $1 AND dedupe_key = $2`, projectID, dedupeKey)
	}
	runsOf := func(t *testing.T, jobID string) int {
		t.Helper()
		return api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, jobID)
	}
	delivery := func(source, dedupeKey string) string {
		return `{"source":"` + source + `","project_id":"` + projectID + `","payload":{"v":1},"dedupe_key":"` + dedupeKey + `"}`
	}

	for _, tc := range []struct{ name, condition string }{
		{"TRIG-095 a target refused by a unique violation", "unique_violation"},
		{"TRIG-095 a target refused by a foreign key violation", "foreign_key_violation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			healthy := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
			broken := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
			api.subscribedSource(t, projectID, tc.condition, jobTarget(healthy.ID), jobTarget(broken.ID))
			api.refuseRunsOf(t, broken.ID, tc.condition)

			status, response := api.dispatch(t, projectID, delivery(tc.condition, tc.condition))

			require.Equal(t, http.StatusServiceUnavailable, status)
			assert.Equal(t, 1, response.Dispatched)
			assert.Equal(t, 1, runsOf(t, healthy.ID))
			assert.Zero(t, runsOf(t, broken.ID))
			assert.Equal(t, 1, events(t, tc.condition))
		})
	}

	t.Run("TRIG-096 a second run waiting on a taken event key", func(t *testing.T) {
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		rec := api.internal(http.MethodPost, "/v1/pipelines", projectID, `{"project_id":"`+projectID+
			`","name":"waiter","slug":"waiter","steps":[{"step_ref":"wait","step_type":"wait_for_event","event_key":"order-paid"}]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		pipelineID := jsonField(t, rec.Body.String(), "id")
		api.subscribedSource(t, projectID, "orders",
			domain.EventSubscription{TargetType: "pipeline", TargetID: pipelineID}, jobTarget(job.ID))
		pipelineRuns := func() int {
			return api.count(t, `SELECT count(*) FROM pipeline_runs WHERE pipeline_id = $1`, pipelineID)
		}

		status, response := api.dispatch(t, projectID, delivery("orders", "order-1"))
		require.Equal(t, http.StatusOK, status)
		require.Equal(t, 2, response.Dispatched)

		status, response = api.dispatch(t, projectID, delivery("orders", "order-2"))

		require.Equal(t, http.StatusServiceUnavailable, status)
		assert.Equal(t, 1, response.Dispatched)
		assert.Equal(t, 2, runsOf(t, job.ID))
		assert.Equal(t, 1, pipelineRuns(), "the refused pipeline run leaves nothing")
		assert.Equal(t, 1, events(t, "order-2"))
	})

	t.Run("TRIG-097 an event whose every target the database refused", func(t *testing.T) {
		broken := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		api.subscribedSource(t, projectID, "all-refused", jobTarget(broken.ID))
		api.refuseRunsOf(t, broken.ID, "unique_violation")

		status, response := api.dispatch(t, projectID, delivery("all-refused", "all-1"))

		require.Equal(t, http.StatusServiceUnavailable, status)
		assert.Zero(t, response.Dispatched)
		require.Len(t, response.Results, 1)
		assert.Equal(t, domain.InboundEventFailed, response.Results[0].Result)
		assert.Equal(t, 1, events(t, "all-1"))
	})
}

// TestEventDispatchRefusesAnEventTheDatabaseCannotStore pins that a value the
// database refuses in the event itself is the sender's error: asking for a
// redelivery would ask for the same refusal forever.
func TestEventDispatchRefusesAnEventTheDatabaseCannotStore(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)

	projectID := testutil.ID("dispatch-unstorable")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-dispatch-unstorable", Name: "dispatch"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	api.subscribedSource(t, projectID, "orders", jobTarget(job.ID))

	send := func(body string, headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/events/dispatch", strings.NewReader(body))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		req.Header.Set("Content-Type", "application/json")
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		rec := httptest.NewRecorder()
		api.srv.ServeHTTP(rec, req)
		return rec
	}
	body := func(source, extra string) string {
		return `{"source":"` + source + `","project_id":"` + projectID + `"` + extra + `}`
	}

	for _, tc := range []struct {
		name    string
		body    string
		headers map[string]string
	}{
		{name: "TRIG-098 a payload with a NUL escape", body: body("orders", `,"payload":{"v":"a\u0000b"},"dedupe_key":"nul-payload"`)},
		{name: "TRIG-099 an Idempotency-Key that is not UTF-8", body: body("orders", `,"payload":{"v":1}`), headers: map[string]string{"Idempotency-Key": "key-\xff\xfe"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureRunsLogs(t)

			rec := send(tc.body, tc.headers)

			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Contains(t, logs.String(), "SQLSTATE 22", "the cause is logged")
			assert.Zero(t, api.count(t, `SELECT count(*) FROM events WHERE project_id = $1`, projectID))
			assert.Zero(t, api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID))
		})
	}

	t.Run("REST-250 a run payload with a NUL escape", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v1/jobs/"+job.ID+"/trigger", projectID, `{"payload":{"v":"a\u0000b"}}`)

		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Zero(t, api.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID))
	})
}
