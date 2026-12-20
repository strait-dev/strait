//go:build integration

package rest

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
)

// dashboardReadHarness serves the read endpoints of the dashboard from a database that holds a
// project with a realistic number of runs.
type dashboardReadHarness struct {
	t          testing.TB
	srv        *Server
	counted    *Server
	roundTrip  *testutil.RoundTrips
	projectID  string
	jobID      string
	runID      string
	wfRunID    string
	pipelineID string
	pool       *pgxpool.Pool
}

func newDashboardReadHarness(tb testing.TB, poolSize, runsPerJob, pipelineRuns int) *dashboardReadHarness {
	tb.Helper()
	ctx := context.Background()
	logger, output := slog.Default(), log.Writer()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	log.SetOutput(io.Discard)
	tb.Cleanup(func() {
		slog.SetDefault(logger)
		log.SetOutput(output)
	})

	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-dashboard-read")
	require.NoError(tb, err)
	tb.Cleanup(func() { db.Cleanup(context.Background()) })
	require.NoError(tb, db.CleanTables(ctx))

	setup := store.New(db.Pool)
	projectID := testutil.ID("dash-read")
	require.NoError(tb, setup.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-dash-read", Name: projectID}))
	_, err = db.Pool.Exec(ctx,
		`INSERT INTO project_settings (project_id, max_queued_runs, max_running_runs) VALUES ($1, 100000000, 100000000)`, projectID)
	require.NoError(tb, err)

	states := []domain.RunStateName{
		domain.RunStateCompleted, domain.RunStateCompleted, domain.RunStateCompleted, domain.RunStateCompleted,
		domain.RunStateFailed, domain.RunStateQueued, domain.RunStateRunning, domain.RunStateCanceled,
	}
	h := &dashboardReadHarness{t: tb, projectID: projectID, pool: db.Pool}
	seeding := tasks.New(tb)
	jobs := make([]*domain.Job, 5)
	for j := range jobs {
		jobs[j] = testutil.MustCreateJob(tb, ctx, setup, &testutil.JobOpts{ProjectID: &projectID})
		seeding.Go(func() {
			for i := range runsPerJob {
				state := states[i%len(states)]
				run := testutil.MustCreateRun(tb, ctx, setup, jobs[j], &testutil.RunOpts{Status: &state})
				if i == 0 && j == 0 {
					h.runID = run.ID
				}
				if i%3 == 0 {
					testutil.MustCreateEvent(tb, ctx, setup, run.ID, nil)
				}
			}
		})
	}
	seeding.Wait()
	h.jobID = jobs[0].ID

	pipeline := testutil.MustCreatePipeline(tb, ctx, setup, &testutil.PipelineOpts{ProjectID: &projectID})
	h.pipelineID = pipeline.ID
	steps := make([]*domain.PipelineStep, 4)
	for i := range steps {
		step := testutil.MustCreatePipelineStep(tb, ctx, setup, pipeline.ID, &testutil.PipelineStepOpts{JobID: &jobs[i%len(jobs)].ID})
		steps[i] = step
	}
	for i := range pipelineRuns {
		wfRun := testutil.MustCreatePipelineRun(tb, ctx, setup, pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &projectID})
		for _, step := range steps {
			testutil.MustCreatePipelineStepRun(tb, ctx, setup, wfRun.ID, step.ID, nil)
		}
		if i == 0 {
			h.wfRunID = wfRun.ID
		}
	}
	_, err = db.Pool.Exec(ctx, `ANALYZE`)
	require.NoError(tb, err)

	// patience is how long a request may wait on the pool before the backpressure gate sheds it.
	serve := func(pool *pgxpool.Pool, patience time.Duration) *Server {
		meters, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool})
		require.NoError(tb, err)
		srv := NewServer(ServerDeps{
			Config: &config.Config{
				InternalSecret:                       "test-secret-value",
				JWTSigningKey:                        testJWTSigningKey,
				DBBackpressureSampleInterval:         100 * time.Millisecond,
				DBBackpressureAcquireWaitThreshold:   patience * 2 / 3,
				DBBackpressureOccupancyThreshold:     0.9,
				DBBackpressureReadOccupancyThreshold: 0.85,
				DBBackpressureMaxWait:                patience,
			},
			Store: store.NewWithContextRouting(pool),
			Queue: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
				TickInterval:  10 * time.Millisecond,
				ConsumerName:  "dash-read-" + uuid.Must(uuid.NewV7()).String(),
				ReceiveWindow: 100,
				RunAdmission:  queue.UsageRunAdmission(meters),
			}),
			TxPool:      pool,
			PoolStatter: loadPoolStatter{pool},
		})
		tb.Cleanup(srv.Close)
		return srv
	}

	// The load runs on a pool of the size of an API pool; the count runs on its own pool, whose
	// connections carry the tracer.
	poolConfig, err := store.NewPoolConfig(&config.Config{DatabaseURL: db.ConnStr, DBMaxConns: int32(poolSize), DBMinConns: int32(poolSize / 5)})
	require.NoError(tb, err)
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	require.NoError(tb, err)
	tb.Cleanup(pool.Close)
	h.srv = serve(pool, 75*time.Millisecond)

	h.roundTrip = &testutil.RoundTrips{ScopedOnly: true}
	countConfig, err := pgxpool.ParseConfig(db.ConnStr)
	require.NoError(tb, err)
	countConfig.MaxConns = 4
	countConfig.ConnConfig.Tracer = h.roundTrip
	countPool, err := pgxpool.NewWithConfig(ctx, countConfig)
	require.NoError(tb, err)
	tb.Cleanup(countPool.Close)
	// The counted server measures round trips one request at a time, so it never sheds: a pool
	// that is slow under the race detector must not turn a count into a 429.
	h.counted = serve(countPool, 10*time.Second)
	return h
}

func (h *dashboardReadHarness) get(srv *Server, ctx context.Context, path string) int {
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", h.projectID)
	rec := httptest.NewRecorder()
	publicidtest.Customer(srv).ServeHTTP(rec, req)
	return rec.Code
}

func (h *dashboardReadHarness) endpoints() []struct{ name, path string } {
	return []struct{ name, path string }{
		{"run_list", "/v2/runs?limit=20"},
		{"run_list_failed", "/v2/runs?status=failed&limit=20"},
		{"run_detail", "/v2/runs/" + h.runID},
		{"job_health", "/v2/jobs/" + h.jobID + "/health"},
		{"queue_stats", "/v2/stats"},
		{"pipeline_run_list", "/v2/runs?limit=20"},
		{"pipeline_run_detail", "/v2/runs/" + h.wfRunID},
	}
}

// moreEndpoints are the reads of the run and pipeline run detail pages.
func (h *dashboardReadHarness) moreEndpoints() []struct{ name, path string } {
	return []struct{ name, path string }{
		{"job_list", "/v2/jobs?limit=20"},
		{"job_detail", "/v2/jobs/" + h.jobID},
		{"run_events", "/v2/runs/" + h.runID + "/events"},
		{"run_children", "/v2/runs?parent_run_id=" + h.runID},
		{"run_lineage", "/v2/runs/" + h.runID + "/lineage"},
		{"run_outputs", "/v2/runs/" + h.runID + "/outputs"},
		{"run_checkpoints", "/v2/runs/" + h.runID + "/checkpoints"},
		{"pipeline_run_graph", "/v2/runs/" + h.wfRunID + "/graph"},
		{"pipeline_run_timeline", "/v2/runs/" + h.wfRunID + "/timeline"},
		{"pipeline_run_explain", "/v2/runs/" + h.wfRunID + "/step-decisions"},
		{"pipeline_list", "/v2/pipelines?limit=20"},
		{"pipeline_runs_of_pipeline", "/v2/runs?target_id=" + h.pipelineID + "&limit=20"},
	}
}

// TestDashboardReadRoundTrips holds the database round trips of the dashboard's read endpoints to
// a budget. Each endpoint reads what it shows in one or two statements however many rows it
// returns, so a statement for each row, which the seeded lists and the four steps of the pipeline
// run would show, fails it.
func TestDashboardReadRoundTrips(t *testing.T) {
	h := newDashboardReadHarness(t, 8, 12, 3)
	budget := map[string]int64{
		"run_list": 1, "run_list_failed": 1, "run_detail": 1, "queue_stats": 1,
		"pipeline_run_list": 1, "run_children": 1, "pipeline_runs_of_pipeline": 1, "job_list": 1, "job_detail": 1, "pipeline_list": 1,
		// The job or the run is read first, so that a caller never sees what is not theirs.
		"job_health": 2, "run_events": 2, "run_outputs": 2, "run_checkpoints": 2,
		"pipeline_run_timeline": 2,
		// Then what the kind of the run adds.
		"pipeline_run_detail": 2, "pipeline_run_explain": 3, "run_lineage": 4, "pipeline_run_graph": 4,
	}
	for _, endpoint := range append(h.endpoints(), h.moreEndpoints()...) {
		t.Run("RUNS-295 "+endpoint.name+" makes no round trip for each row", func(t *testing.T) {
			ctx := h.roundTrip.Scope(context.Background())
			// The first request prepares its statements on the connection.
			require.Equal(t, http.StatusOK, h.get(h.counted, ctx, endpoint.path))
			h.roundTrip.Reset()
			require.Equal(t, http.StatusOK, h.get(h.counted, ctx, endpoint.path))
			want, listed := budget[endpoint.name]
			require.True(t, listed, "no budget for %s", endpoint.name)
			assert.LessOrEqual(t, h.roundTrip.Count(), want)
			t.Logf("TRIPS endpoint=%s trips=%d budget=%d", endpoint.name, h.roundTrip.Count(), want)
		})
	}
}

// TestDashboardReadsUnderLoad measures the dashboard's read endpoints with closed-loop clients.
// It asserts nothing about speed and runs only when STRAIT_API_LOAD is set:
//
//	STRAIT_API_LOAD=1 go test -tags integration -run TestDashboardReadsUnderLoad -v ./internal/rest/
//
// STRAIT_API_LOAD_CLIENTS (default 200) is the number of clients, STRAIT_API_LOAD_POOL (default
// 23, the API pool of a node with 50 connections) the size of the pool, and STRAIT_API_LOAD_RUNS
// (default 600) the runs seeded for each of 5 jobs. STRAIT_API_LOAD_ENDPOINT names the one
// endpoint to measure.
func TestDashboardReadsUnderLoad(t *testing.T) {
	if os.Getenv("STRAIT_API_LOAD") == "" {
		t.Skip("set STRAIT_API_LOAD=1 to measure")
	}
	clients, poolSize := 200, 23
	for name, target := range map[string]*int{"STRAIT_API_LOAD_CLIENTS": &clients, "STRAIT_API_LOAD_POOL": &poolSize} {
		if env := os.Getenv(name); env != "" {
			n, err := strconv.Atoi(env)
			require.NoError(t, err)
			*target = n
		}
	}
	const (
		warmup  = 2 * time.Second
		measure = 6 * time.Second
	)
	runs := 600
	if env := os.Getenv("STRAIT_API_LOAD_RUNS"); env != "" {
		n, err := strconv.Atoi(env)
		require.NoError(t, err)
		runs = n
	}
	h := newDashboardReadHarness(t, poolSize, runs, 200)
	ctx := context.Background()

	for _, endpoint := range h.endpoints() {
		if only := os.Getenv("STRAIT_API_LOAD_ENDPOINT"); only != "" && only != endpoint.name {
			continue
		}
		type sample struct {
			ok, shed, other int
			latencies       []time.Duration
		}
		perClient := make([]sample, clients)
		start := time.Now()
		from, until := start.Add(warmup), start.Add(warmup+measure)
		running := tasks.New(t)
		for c := range clients {
			running.Go(func() {
				mine := &perClient[c]
				for time.Now().Before(until) {
					began := time.Now()
					code := h.get(h.srv, ctx, endpoint.path)
					counted := began.After(from) && began.Before(until)
					switch {
					case code == http.StatusTooManyRequests:
						if counted {
							mine.shed++
						}
						time.Sleep(50 * time.Millisecond)
					case code < http.StatusBadRequest:
						if counted {
							mine.ok++
							mine.latencies = append(mine.latencies, time.Since(began))
						}
					default:
						if counted {
							mine.other++
						}
					}
				}
			})
		}
		running.Wait()
		var total sample
		for _, s := range perClient {
			total.ok, total.shed, total.other = total.ok+s.ok, total.shed+s.shed, total.other+s.other
			total.latencies = append(total.latencies, s.latencies...)
		}
		slices.Sort(total.latencies)
		percentile := func(p int) float64 {
			if len(total.latencies) == 0 {
				return 0
			}
			return float64(total.latencies[min(len(total.latencies)*p/100, len(total.latencies)-1)].Microseconds()) / 1000
		}
		t.Logf("%s", strings.TrimSpace(fmt.Sprintf(
			"READ endpoint=%s clients=%d pool=%d ok_rps=%.0f shed_pct=%.1f other=%d p50_ms=%.1f p99_ms=%.1f",
			endpoint.name, clients, poolSize, float64(total.ok)/measure.Seconds(),
			100*float64(total.shed)/float64(max(total.ok+total.shed+total.other, 1)), total.other,
			percentile(50), percentile(99))))
	}
}
