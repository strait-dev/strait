//go:build integration

package e2e_test

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/publicid/publicidtest"
	"strait/internal/queue"
	"strait/internal/rest"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
	"strait/internal/worker"
	"strait/internal/workflowclient"
	"strait/internal/workflows"
)

const (
	meterSigningSecret = "a-signing-secret-of-at-least-32-bytes-for-the-meter"
	meterSteps         = 200
)

// meterRig is a server wired as the product wires it for what a run counts: the queue meters each run it creates,
// the workflows service and the replays count through the queue, and the customer's code is the real client behind an
// HTTP server.
type meterRig struct {
	srv       *rest.Server
	queue     *queue.PgQueQueue
	engine    *workflows.Engine
	project   string
	job       string
	jobSlug   string
	workflows map[string]string
}

// newMeterRig returns a rig of a new project under limits, the JSON of USAGE_LIMITS. Its job is delivered to endpoint.
func newMeterRig(t *testing.T, limits, endpoint string) *meterRig {
	t.Helper()
	mustClean(t)
	r := &meterRig{project: testutil.ID("proj-meter-" + newID()), jobSlug: "meter-" + newID(), workflows: map[string]string{}}

	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	meter, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: testEnv.DB.Pool, Limits: parsed})
	require.NoError(t, err)
	r.queue = queue.NewPgQueQueue(testEnv.DB.Pool, queue.NewPostgresRunWriter(testEnv.DB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "e2e-" + uuid.Must(uuid.NewV7()).String(),
		ReceiveWindow: 100,
		RunAdmission:  queue.UsageRunAdmission(meter),
	})
	t.Cleanup(startTicker(r.queue))

	created := func(ctx context.Context, tx store.DBTX, run *domain.WorkflowRun) error {
		return r.queue.WorkflowRunCreatedInTx(ctx, tx, queue.WorkflowRunReady{
			RunID: run.ID, ProjectID: run.ProjectID, Priority: run.Priority, Mode: run.DispatchMode,
		})
	}
	service, err := workflows.New(workflows.Config{
		Store: testStore, CheckURL: func(context.Context, string) error { return nil }, RunCreated: created,
	})
	require.NoError(t, err)
	r.srv = closeAfterTest(t, rest.NewServer(rest.ServerDeps{
		Config: &config.Config{
			InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, MaxBulkTriggerItems: 500,
			SecretEncryptionKey: testEncryptionKey, EncryptionKey: testEncryptionKey,
		},
		Store: testStore, Queue: r.queue, TxPool: testEnv.DB.Pool, Workflows: service, Encryptor: newSTR526Encryptor(t),
	}))
	pipelineEngine := pipelines.NewPipelineEngine(testStore, r.queue, slog.Default())
	withRunControls(t, r.srv, r.queue, pipelineEngine, pipelines.NewStepCallback(testStore, pipelineEngine, slog.Default()))
	r.srv.SetWorkflowStepRoutes(workflows.NewStepRoutes(workflows.NewSaver(testStore), testJWTSigningKey))
	r.engine, err = workflows.NewEngine(testStore, workflows.EngineConfig{
		RunTokenKey: testJWTSigningKey, Client: &http.Client{Transport: http.DefaultTransport},
	})
	require.NoError(t, err)

	r.job = asString(t, wfCreateJob(t, r.srv, r.project, "Metered", r.jobSlug), "id")
	_, err = testEnv.DB.Pool.Exec(t.Context(),
		`UPDATE jobs SET endpoint_url = $1, max_attempts = 4, retry_strategy = 'custom', retry_delays_secs = '{1,1,1}' WHERE id = $2`,
		endpoint, r.job)
	require.NoError(t, err)
	w := wfProjectReq(t, r.srv, r.project, http.MethodPatch, "/v2/jobs/"+r.job+"/", mustJSON(t, map[string]any{"endpoint_signing_secret": meterSigningSecret}))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	primeHTTPQueue(t, r.queue)
	return r
}

// registerWorkflows serves the customer's workflows over HTTP and registers them.
func (r *meterRig) registerWorkflows(t *testing.T) {
	t.Helper()
	apiServer := httptest.NewServer(r.srv)
	t.Cleanup(apiServer.Close)
	customer := httptest.NewServer(workflowclient.NewHandler(workflowclient.Options{
		Secrets: []string{meterSigningSecret}, API: apiServer.URL, HTTPClient: apiServer.Client(), CodeVersion: "v1",
		Workflows: map[string]workflowclient.Workflow{
			"steps": func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
				for i := range meterSteps {
					if i == meterSteps/2 {
						if err := c.Sleep("pause", time.Millisecond); err != nil {
							return nil, err
						}
					}
					if _, err := c.Run(fmt.Sprintf("step-%d", i), func(context.Context, workflowclient.StepInfo) (any, error) {
						return i, nil
					}); err != nil {
						return nil, err
					}
				}
				return "done", nil
			},
			"fails": func(*workflowclient.Context, jsontext.Value) (any, error) {
				return nil, &workflowclient.Error{Type: "Broken", Message: "the workflow fails"}
			},
		},
	}))
	t.Cleanup(customer.Close)
	w := r.send(t, "/v2/workflows/register", mustJSON(t, map[string]any{
		"protocol": "1.0", "code_version": "v1", "url": customer.URL, "signing_secret": meterSigningSecret,
		"workflows": []map[string]any{{"slug": "steps"}, {"slug": "fails"}},
	}))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	registered, ok := mustDecodeObject(t, w)["workflows"].([]any)
	require.True(t, ok)
	for _, entry := range registered {
		workflow, ok := entry.(map[string]any)
		require.True(t, ok)
		r.workflows[asString(t, workflow, "slug")] = asString(t, workflow, "workflow_id")
	}
}

func (r *meterRig) send(t *testing.T, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	return wfProjectReq(t, r.srv, r.project, http.MethodPost, path, body)
}

// create sends a request that creates a run and returns the run's id.
func (r *meterRig) create(t *testing.T, path string) string {
	t.Helper()
	w := r.send(t, path, `{"payload":{}}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	return asString(t, mustDecodeObject(t, w), "id")
}

// spawn starts a child run of the running run parent, as the customer's code does with its run token.
func (r *meterRig) spawn(t *testing.T, parent string) string {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sdk/runs/"+parent+"/spawn",
		strings.NewReader(fmt.Sprintf(`{"job_slug":%q,"project_id":%q,"payload":{}}`, r.jobSlug, r.project)))
	req.Header.Set("Authorization", "Bearer "+makeE2ERunToken(t, parent))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	publicidtest.Customer(r.srv).ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	return asString(t, mustDecodeObject(t, w), "id")
}

// startExecutor runs the worker's executor on the queue of the rig, and the scheduler's pass that queues due retries.
func (r *meterRig) startExecutor(t *testing.T) {
	t.Helper()
	pool := worker.NewPool(1)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool: pool, Queue: r.queue, Wake: make(chan struct{}, 1), Store: testStore, TxPool: testEnv.DB.Pool,
		PollInterval: 25 * time.Millisecond, HeartbeatInterval: time.Hour, MaxDequeueBatchSize: 1,
		AllowPrivateEndpoints: true, SecretDecryptor: newSTR526Encryptor(t), JWTSigningKey: testJWTSigningKey,
	})
	ctx, cancel := context.WithCancel(context.Background())
	running := tasks.New(t)
	running.Go(func() { exec.Run(ctx) })
	t.Cleanup(func() {
		stop, stopped := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopped()
		assert.NoError(t, exec.Shutdown(stop))
		cancel()
		running.Wait()
		exec.CloseCache()
		_ = pool.Shutdown(stop)
	})
}

// deadJobRun triggers a run of the job, claims it and ends it as a dead letter.
func (r *meterRig) deadJobRun(t *testing.T) string {
	t.Helper()
	run := r.create(t, "/v2/jobs/"+r.job+"/trigger")
	require.Equal(t, run, dequeueRunEventually(t, r.queue).ID)
	require.NoError(t, testStore.UpdateRunStatus(t.Context(), run, domain.RunStateRunning, domain.RunStateDeadLetter,
		map[string]any{"failure_reason": domain.FailureReasonJobError}))
	return run
}

func (r *meterRig) state(t *testing.T, run string) (state string, attempt int) {
	t.Helper()
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
		`SELECT state, attempt FROM runs WHERE id = $1`, run).Scan(&state, &attempt))
	return state, attempt
}

// callUntil makes the calls of a workflow run, as the executor does with its claims, until the run is in the state to.
// It fires the timers that are due between the calls. It returns how many calls it made.
func (r *meterRig) callUntil(t *testing.T, run string, to domain.RunStateName) int {
	t.Helper()
	ctx := t.Context()
	timers := workflows.NewWaitTimers(testStore, nil, nil)
	calls := 0
	require.Eventually(t, func() bool {
		_, err := timers.FireTaken(ctx, func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
			return q.TakeDueTimers(ctx, timers.TimerKinds(), 100)
		})
		require.NoError(t, err)
		_, err = testEnv.DB.Pool.Exec(ctx,
			`UPDATE runs SET next_retry_at = now() WHERE id = $1 AND next_retry_at > now()`, run)
		require.NoError(t, err)
		_, err = r.queue.ActivateDueRuns(ctx, 100)
		require.NoError(t, err)
		claimed, err := r.queue.DequeueN(ctx, 1)
		require.NoError(t, err)
		for i := range claimed {
			require.Equal(t, run, claimed[i].ID)
			_, err := r.engine.RunCall(ctx, run, claimed[i].ClaimGeneration)
			require.NoError(t, err)
			calls++
		}
		state, _ := r.state(t, run)
		return state == string(to)
	}, 30*time.Second, 20*time.Millisecond, "the run never gets to %s", to)
	return calls
}

// counted returns what the runs meter of the project holds and how many run rows the project has.
func (r *meterRig) counted(t *testing.T) (metered, runs int64) {
	t.Helper()
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(), `
		SELECT (SELECT COALESCE(sum(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'runs'),
		       (SELECT count(*) FROM runs WHERE project_id = $1)`, r.project).Scan(&metered, &runs))
	return metered, runs
}

func (r *meterRig) requireCounted(t *testing.T, want int64, msg string) {
	t.Helper()
	metered, runs := r.counted(t)
	assert.Equal(t, want, runs, "runs of the project: %s", msg)
	assert.Equal(t, want, metered, "runs meter: %s", msg)
}

// Outside systems bill from the runs meter, so these tests read it after the request, the retry or the replay that
// a customer makes, through the routes, the queue, the executor and the workflow engine.
func TestRunsMeterE2E(t *testing.T) {
	const endpoint = "https://example.com/never-called"

	t.Run("USE-002 a child and a grandchild run that a run spawns each count once", func(t *testing.T) {
		r := newMeterRig(t, "", endpoint)
		parent := r.create(t, "/v2/jobs/"+r.job+"/trigger")
		r.requireCounted(t, 1, "the parent")
		require.Equal(t, parent, dequeueRunEventually(t, r.queue).ID)
		child := r.spawn(t, parent)
		r.requireCounted(t, 2, "the parent and its child")
		require.Equal(t, child, dequeueRunEventually(t, r.queue).ID)
		r.spawn(t, child)
		r.requireCounted(t, 3, "the parent, its child and its grandchild")
	})

	t.Run("RUNS-209 USE-003 a run retried three times counts once and a used up limit does not stop its retries", func(t *testing.T) {
		var calls atomic.Int32
		customer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if calls.Add(1) < 4 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		t.Cleanup(customer.Close)
		r := newMeterRig(t, `{"default":{"runs_per_day":1}}`, customer.URL)
		run := r.create(t, "/v2/jobs/"+r.job+"/trigger")
		r.startExecutor(t)
		require.Eventually(t, func() bool {
			_, err := r.queue.ActivateDueRuns(t.Context(), 100)
			require.NoError(t, err)
			state, _ := r.state(t, run)
			return state == string(domain.RunStateCompleted)
		}, 30*time.Second, 25*time.Millisecond, "the run never completes")
		_, attempt := r.state(t, run)
		assert.Equal(t, 4, attempt)
		assert.EqualValues(t, 4, calls.Load(), "the endpoint was called once for each attempt")
		r.requireCounted(t, 1, "one run of four attempts")
	})

	t.Run("USE-004 a workflow run of 200 steps and two calls counts once", func(t *testing.T) {
		r := newMeterRig(t, "", endpoint)
		r.registerWorkflows(t)
		run := r.create(t, "/v2/workflows/"+r.workflows["steps"]+"/trigger")
		r.requireCounted(t, 1, "the run before its first call")
		assert.Equal(t, 2, r.callUntil(t, run, domain.RunStateCompleted), "one call before the sleep and one after")
		var steps int
		require.NoError(t, testEnv.DB.Pool.QueryRow(t.Context(),
			`SELECT count(*) FROM workflow_run_steps WHERE run_id = $1 AND kind = 'run'`, run).Scan(&steps))
		assert.Equal(t, meterSteps, steps)
		r.requireCounted(t, 1, "the run after its steps")
		var others int
		require.NoError(t, testEnv.DB.Pool.QueryRow(t.Context(),
			`SELECT count(*) FROM usage_daily WHERE project_id = $1 AND meter NOT IN ('runs', 'compute_cost')`, r.project).Scan(&others))
		assert.Zero(t, others, "a step counts on no meter")
	})

	t.Run("USE-005 a replayed job run counts one more and a refused second replay counts nothing", func(t *testing.T) {
		r := newMeterRig(t, "", endpoint)
		run := r.deadJobRun(t)
		r.requireCounted(t, 1, "the dead letter")
		w := r.send(t, "/v2/runs/"+run+"/replay", `{"from":"start"}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		r.requireCounted(t, 2, "the run and its replay")
		w = r.send(t, "/v2/runs/"+run+"/replay", `{"from":"start"}`)
		require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
		r.requireCounted(t, 2, "the refused second replay")
	})

	t.Run("USE-005 a replay of a dead workflow run counts one more and a repeat of the request counts nothing", func(t *testing.T) {
		r := newMeterRig(t, "", endpoint)
		r.registerWorkflows(t)
		run := r.create(t, "/v2/workflows/"+r.workflows["fails"]+"/trigger")
		r.callUntil(t, run, domain.RunStateDeadLetter)
		r.requireCounted(t, 1, "the dead letter, however many calls it made")
		for _, want := range []int{http.StatusCreated, http.StatusConflict} {
			w := r.send(t, "/v2/runs/"+run+"/replay", `{"from":"start"}`)
			require.Equal(t, want, w.Code, w.Body.String())
			r.requireCounted(t, 2, "the run and its one replay")
		}
	})

	t.Run("USE-008 a job run, a replay and a workflow run over the limit count nothing and leave no row", func(t *testing.T) {
		r := newMeterRig(t, `{"default":{"runs_per_day":1}}`, endpoint)
		r.registerWorkflows(t)
		run := r.deadJobRun(t)

		for path, body := range map[string]string{
			"/v2/jobs/" + r.job + "/trigger":                     `{"payload":{}}`,
			"/v2/runs/" + run + "/replay":                        `{"from":"start"}`,
			"/v2/workflows/" + r.workflows["steps"] + "/trigger": `{"payload":{}}`,
		} {
			w := r.send(t, path, body)
			assert.Equal(t, http.StatusTooManyRequests, w.Code, "%s: %s", path, w.Body.String())
			assert.Contains(t, w.Body.String(), "limit_exceeded", path)
			r.requireCounted(t, 1, "after a refused "+path)
		}
		var costs int
		require.NoError(t, testEnv.DB.Pool.QueryRow(t.Context(), `
			SELECT (SELECT count(*) FROM billing_cost_events WHERE project_id = $1)
			     + (SELECT count(*) FROM cost_reservations WHERE project_id = $1)`, r.project).Scan(&costs))
		assert.Zero(t, costs, "a refused run leaves no cost row")
	})

	t.Run("USE-009 a run of a schedule counts once, and a second pass of the same hour counts nothing", func(t *testing.T) {
		r := newMeterRig(t, "", endpoint)
		w := wfProjectReq(t, r.srv, r.project, http.MethodPost, "/v2/schedules", `{"target":{"kind":"job","id":"`+r.job+`"},"name":"hourly","cron":"0 * * * *","payload":{}}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		// The schedule was set yesterday and the time of this hour has not fired.
		_, err := testEnv.DB.Pool.Exec(t.Context(),
			`UPDATE schedules SET next_fire_at = date_trunc('hour', now()) WHERE project_id = $1`, r.project)
		require.NoError(t, err)
		schedules := scheduler.NewCronScheduler(store.NewWithContextRouting(testEnv.DB.Pool), r.queue, nil)
		for range 2 {
			_, err := schedules.FireDue(store.PlatformContext(t.Context(), store.PlatformScheduler))
			require.NoError(t, err)
		}
		r.requireCounted(t, 1, "the run of the schedule")
	})

	t.Run("USE-009 a run of an event source counts once", func(t *testing.T) {
		r := newMeterRig(t, "", endpoint)
		w := r.send(t, "/v2/event-sources", `{"project_id":"`+r.project+`","name":"orders"}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		source := asString(t, mustDecodeObject(t, w), "id")
		w = r.send(t, "/v2/event-triggers", `{"event_source_id":"`+source+`","target":{"kind":"job","id":"`+r.job+`"}}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		r.requireCounted(t, 0, "before the event")
		w = r.send(t, "/v2/events", `{"project_id":"`+r.project+`","source":"orders","payload":{}}`)
		require.Less(t, w.Code, http.StatusMultipleChoices, w.Body.String())
		r.requireCounted(t, 1, "the run of the event")
	})
}
