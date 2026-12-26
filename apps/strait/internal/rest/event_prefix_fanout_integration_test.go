//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/publicid/publicidtest"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// statementCounter counts the statements a pool sends, which is the round trips of the request
// that uses it.
type statementCounter struct {
	n    atomic.Int64
	mu   sync.Mutex
	text map[string]int
}

func (c *statementCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	c.n.Add(1)
	c.mu.Lock()
	if c.text == nil {
		c.text = map[string]int{}
	}
	c.text[savepointName.ReplaceAllString(strings.Join(strings.Fields(data.SQL), " "), "sp_N")]++
	c.mu.Unlock()
	return ctx
}

var savepointName = regexp.MustCompile(`sp_[0-9]+`)

// TraceBatchStart counts a batch as the one round trip it is.
func (c *statementCounter) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.n.Add(1)
	return ctx
}

// TraceBatchQuery records the text of a statement sent in a batch without counting a round trip.
func (c *statementCounter) TraceBatchQuery(_ context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	c.mu.Lock()
	if c.text == nil {
		c.text = map[string]int{}
	}
	c.text["(batched) "+savepointName.ReplaceAllString(strings.Join(strings.Fields(data.SQL), " "), "sp_N")]++
	c.mu.Unlock()
}

func (c *statementCounter) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// reset clears the count and the statement text it has seen.
func (c *statementCounter) reset() {
	c.n.Store(0)
	c.mu.Lock()
	c.text = nil
	c.mu.Unlock()
}

// top returns the statements sent most often, as "count: text".
func (c *statementCounter) top(limit int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	type row struct {
		sql string
		n   int
	}
	rows := make([]row, 0, len(c.text))
	for sql, n := range c.text {
		rows = append(rows, row{sql, n})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].n > rows[j].n })
	if len(rows) > limit {
		rows = rows[:limit]
	}
	out := make([]string, len(rows))
	for i, r := range rows {
		text := r.sql
		if len(text) > 150 {
			text = text[:150]
		}
		out[i] = fmt.Sprintf("%d: %s", r.n, text)
	}
	return out
}

func (c *statementCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// countingAppRolePool is appRoleScopedPool with every statement counted.
func countingAppRolePool(tb testing.TB, db *testutil.TestDB, counter *statementCounter) platformDefaultPool {
	tb.Helper()
	cfg := db.Pool.Config()
	cfg.MaxConns = 10
	cfg.ConnConfig.Tracer = counter
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	conns, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(tb, err)
	tb.Cleanup(conns.Close)
	return platformDefaultPool{store.NewScopedPool(conns, conns, false)}
}

// An event wakes its waits in transitions of a fixed number of round trips each, so its round
// trips are set by the number of transitions and not by the waits in them.
const (
	// maxRoundTripsPerSend bounds the round trips of one send to up to a thousand waits and of its
	// delivery: the request's own bookkeeping and the batches of the timer driver.
	maxRoundTripsPerSend = 75
	// maxRoundTripsPerResumedWait is the same bound as a share of the waits of a full page.
	maxRoundTripsPerResumedWait = 0.5
	// maxRoundTripsPerChunk is what one more chunk of waits may add.
	maxRoundTripsPerChunk = 40
)

// fanoutHarness is a server over a counting pool, the request transaction and a project bucket
// that fills its lease at the commit.
type fanoutHarness struct {
	db         *testutil.TestDB
	q          *store.Queries
	srv        *Server
	engine     *pipelines.PipelineEngine
	runQueue   *queue.PgQueQueue
	driver     *pipelines.TimerDriver
	statements *statementCounter
}

func newFanoutHarness(t *testing.T) *fanoutHarness {
	t.Helper()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(context.Background()))
	return startFanoutHarness(t, db)
}

// withoutLeases is another server on the same database, which holds no tokens of any bucket yet.
func (h *fanoutHarness) withoutLeases(t *testing.T) *Server {
	t.Helper()
	return startFanoutHarness(t, h.db).srv
}

func startFanoutHarness(t *testing.T, db *testutil.TestDB) *fanoutHarness {
	t.Helper()
	statements := &statementCounter{}
	requests := countingAppRolePool(t, db, statements)
	q := store.NewWithContextRouting(requests)
	bucket := queue.NewBackpressure(db.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    1000,
		DefaultRefillPerSec: 500,
		LocalLeaseSize:      32,
	}, true)
	runQueue := queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool, queue.WithBackpressureController(bucket)),
		queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  "api-event-fanout-" + uuid.Must(uuid.NewV7()).String(),
			ReceiveWindow: 100,
		})
	definitions := pipelines.NewDefinitionCache(pipelines.PipelineDefinitionCacheConfig{})
	engine := pipelines.NewPipelineEngine(q, runQueue, slog.Default()).WithDefinitionCache(definitions)
	callback := pipelines.NewStepCallback(q, engine, slog.Default()).WithDefinitionCache(definitions)
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			RequestTimeout:      2 * time.Minute,
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		},
		Store:            q,
		TxPool:           requests,
		Queue:            runQueue,
		PipelineEngine:   engine,
		PipelineCallback: callback,
	})
	closeOnCleanup(t, srv)
	withRunControls(t, srv)
	return &fanoutHarness{
		db: db, q: q, srv: srv, engine: engine, runQueue: runQueue, statements: statements,
		driver: pipelines.NewTimerDriver(q, callback, "", slog.Default()),
	}
}

// newProject creates a project with a job whose route is ready.
func (h *fanoutHarness) newProject(t *testing.T) (string, *domain.Job) {
	t.Helper()
	ctx := context.Background()
	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err := h.db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "event fanout project")
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, h.q, &testutil.JobOpts{ProjectID: &projectID})
	require.NoError(t, h.runQueue.PrepareRouteForJob(ctx, job))
	return projectID, job
}

// fanoutShape is a pipeline that waits on an event: either another job step follows the wait, or
// the wait is the last step and the event ends the pipeline run.
type fanoutShape struct {
	name      string
	key       string
	projectID string
	wf        *domain.Pipeline
	follows   bool
}

func (h *fanoutHarness) newShape(t *testing.T, projectID string, job *domain.Job, name, key string, follows bool) fanoutShape {
	t.Helper()
	ctx := context.Background()
	slug := key
	wf := testutil.MustCreatePipeline(t, ctx, h.q, &testutil.PipelineOpts{ProjectID: &projectID, Slug: &slug})
	wait := testutil.BuildPipelineStep(wf.ID, nil)
	wait.JobID = ""
	wait.StepRef = "wait"
	wait.StepType = domain.PipelineStepTypeWaitForEvent
	wait.EventKey = key + "-{{run}}"
	wait.EventTimeoutSecs = 900
	require.NoError(t, testutil.AddPipelineStep(ctx, h.q, wait))
	if follows {
		after := testutil.BuildPipelineStep(wf.ID, &testutil.PipelineStepOpts{JobID: &job.ID, DependsOn: []string{"wait"}})
		after.StepRef = "after"
		require.NoError(t, testutil.AddPipelineStep(ctx, h.q, after))
	}
	return fanoutShape{name: name, key: key, projectID: projectID, wf: wf, follows: follows}
}

// park triggers n pipeline runs of the shape, each waiting on its own key under the batch prefix.
// The runs are independent, so they are started side by side.
func (h *fanoutHarness) park(t *testing.T, sh fanoutShape, batch string, n int) {
	t.Helper()
	require.NoError(t, tick.ForEachIndex(context.Background(), 8, "trigger", n, func(ctx context.Context, i int) error {
		payload, err := json.Marshal(map[string]any{"run": fmt.Sprintf("%s-%06d", batch, i)})
		if err != nil {
			return err
		}
		_, err = h.engine.TriggerPipeline(ctx, sh.wf.ID, sh.projectID, payload, "test", nil, nil)
		return err
	}))
}

func (h *fanoutHarness) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, h.db.Pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

func (h *fanoutHarness) runs(t *testing.T, projectID string) int {
	t.Helper()
	return h.count(t, `SELECT count(*)::int FROM runs WHERE project_id = $1 AND kind <> 'pipeline'`, projectID)
}

func (h *fanoutHarness) waiting(t *testing.T, sh fanoutShape, batch string) int {
	t.Helper()
	return h.count(t, `SELECT count(*)::int FROM run_waits WHERE event_key LIKE $1 AND status = 'waiting'`, sh.key+"-"+batch+"-%")
}

// send sends one event to each key of the batch, delivers them, and returns how many were sent.
func (h *fanoutHarness) send(t *testing.T, sh fanoutShape, batch string) (int, time.Duration) {
	t.Helper()
	w := httptest.NewRecorder()
	begin := time.Now()
	publicidtest.Customer(h.srv).ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/events",
		`{"key_prefix":"`+sh.key+"-"+batch+`-","payload":{"go":true}}`, sh.projectID))
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	var body struct {
		Sent int `json:"sent"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	for {
		taken, err := h.driver.FireDue(context.Background())
		require.NoError(t, err)
		if taken == 0 {
			return body.Sent, time.Since(begin)
		}
	}
}

// TestIntegration_EventPrefixFanout pins that one event resumes every pipeline run waiting on a
// key prefix in a number of round trips that does not grow with the waits, through the server's
// request transaction and a project bucket that fills its lease at the commit.
func TestIntegration_EventPrefixFanout(t *testing.T) {
	h := newFanoutHarness(t)
	projectID, job := h.newProject(t)
	shapes := []fanoutShape{
		h.newShape(t, projectID, job, "a job step follows the wait", "fanout", true),
		h.newShape(t, projectID, job, "the wait ends the pipeline", "fanout-last", false),
	}

	// The prefix send lists up to a thousand waits, so the budget covers a full page.
	roundTrips := map[string]int64{}
	for _, sh := range shapes {
		for _, n := range []int{100, 1000} {
			t.Run(fmt.Sprintf("TRIG-090 one event resumes %d waiting runs in a fixed number of round trips when %s", n, sh.name), func(t *testing.T) {
				batch := fmt.Sprintf("b%d", n)
				h.park(t, sh, batch, n)
				require.Equal(t, n, h.waiting(t, sh, batch))
				before := h.runs(t, projectID)

				h.statements.reset()
				sentKeys, took := h.send(t, sh, batch)
				sent := h.statements.n.Load()
				roundTrips[fmt.Sprintf("%s/%d", sh.key, n)] = sent

				assert.Equal(t, n, sentKeys)
				assert.Zero(t, h.waiting(t, sh, batch), "every wait was received")
				perWait := float64(sent) / float64(n)
				t.Logf("one send of %d waits took %s and %d round trips, %.3f per wait", n, took, sent, perWait)
				if testing.Verbose() {
					for _, line := range h.statements.top(25) {
						t.Log(line)
					}
				}
				assert.LessOrEqual(t, sent, int64(maxRoundTripsPerSend), "round trips of one send of %d waits", n)
				if n >= 1000 {
					assert.LessOrEqual(t, perWait, maxRoundTripsPerResumedWait, "round trips of one resumed wait")
				}
				// A hang of the request on itself ends at the request timeout, far over this.
				assert.Less(t, took, 10*time.Second, "one send of %d waits took %s", n, took)

				like := sh.key + "-" + batch + "-%"
				assert.Equal(t, n, h.count(t, `SELECT count(*)::int FROM run_waits
					WHERE event_key LIKE $1 AND status = 'received' AND sent_by = $2 AND response_payload = '{"go": true}'::jsonb`,
					like, "api-key:"+projectID), "each wait holds the event and who sent it")
				assert.Equal(t, n, h.count(t, `SELECT count(*)::int FROM run_waits e JOIN pipeline_step_runs s ON s.id = e.pipeline_step_run_id
					WHERE e.event_key LIKE $1 AND s.status = 'completed' AND s.output = '{"go": true}'::jsonb`, like),
					"each wait's step completed with the event")
				created := h.runs(t, projectID) - before
				if sh.follows {
					assert.Equal(t, n, created, "each resumed run started its next step")
					assert.Equal(t, n, h.count(t, `SELECT count(*)::int FROM run_waits e JOIN pipeline_step_runs s
						ON s.pipeline_run_id = e.pipeline_run_id AND s.step_ref = 'after'
						WHERE e.event_key LIKE $1 AND s.status = 'running' AND s.job_run_id IS NOT NULL`, like))
				} else {
					assert.Zero(t, created)
					assert.Equal(t, n, h.count(t, `SELECT count(*)::int FROM run_waits e JOIN runs w ON w.id = e.pipeline_run_id
						WHERE e.event_key LIKE $1 AND w.state = 'completed' AND w.finished_at IS NOT NULL`, like),
						"the event ended each pipeline run")
				}
			})
		}
		// The send does not grow with the waits it resumes: ten times the waits costs one more chunk.
		t.Run("TRIG-090 the round trips of a send do not grow with its waits when "+sh.name, func(t *testing.T) {
			small, large := roundTrips[fmt.Sprintf("%s/%d", sh.key, 100)], roundTrips[fmt.Sprintf("%s/%d", sh.key, 1000)]
			require.NotZero(t, small)
			assert.LessOrEqual(t, large, small+maxRoundTripsPerChunk, "100 waits took %d round trips, 1000 took %d", small, large)
		})
	}
}

// TestIntegration_EventPrefixFanoutAdmission pins that an event never starts more runs than the
// project's bucket holds, and that the waits it cannot admit yet are woken by the same event later.
func TestIntegration_EventPrefixFanoutAdmission(t *testing.T) {
	ctx := context.Background()
	h := newFanoutHarness(t)
	projectID, job := h.newProject(t)
	sh := h.newShape(t, projectID, job, "a job step follows the wait", "admit", true)
	const waits, held = 60, 25
	h.park(t, sh, "b", waits)
	server := startFanoutHarness(t, h.db) // holds no tokens of the bucket yet
	setBucket := func(tokens int) {
		_, err := h.db.Pool.Exec(ctx, `
			INSERT INTO project_rate_limits (project_id, tokens, max_tokens, refill_per_sec, last_refill_at, updated_at)
			VALUES ($1, $2, 1000, 0, now(), now())
			ON CONFLICT (project_id) DO UPDATE SET tokens = $2, refill_per_sec = 0, last_refill_at = now()`, projectID, tokens)
		require.NoError(t, err)
	}
	halves := func(t *testing.T) int {
		t.Helper()
		return h.count(t, `SELECT count(*)::int FROM run_waits e JOIN pipeline_step_runs s
			ON s.pipeline_run_id = e.pipeline_run_id AND s.step_ref = 'after'
			WHERE e.event_key LIKE 'admit-b-%' AND (e.status = 'received') <> (s.status = 'running')`)
	}

	t.Run("TRIG-090 an event starts no more runs than the bucket holds and leaves the rest waiting", func(t *testing.T) {
		setBucket(held)
		server.send(t, sh, "b")

		started := h.runs(t, projectID)
		assert.LessOrEqual(t, started, held, "the bucket was overdrawn")
		assert.Equal(t, waits-started, h.waiting(t, sh, "b"), "the waits it could not admit are still waiting")
		assert.Zero(t, halves(t), "a wait and the step after it move together")
	})

	t.Run("TRIG-090 the same event wakes the waits it could not admit when the bucket has tokens", func(t *testing.T) {
		setBucket(1000)
		require.Eventually(t, func() bool {
			_, err := h.db.Pool.Exec(ctx, `UPDATE timers SET fire_at = now() WHERE kind IN ('event_delivery', 'event_match')`)
			require.NoError(t, err)
			_, err = server.driver.FireDue(ctx)
			require.NoError(t, err)
			return h.waiting(t, sh, "b") == 0
		}, time.Minute, 10*time.Millisecond)

		assert.Equal(t, waits, h.runs(t, projectID), "every wait started its next step once")
		assert.Zero(t, halves(t))
	})
}
