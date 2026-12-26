//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// splitStack is one process of each split mode, sharing one Postgres and one
// Redis as the deployment guide describes. They run inside the test process
// through the same entrypoint the binary uses.
type splitStack struct {
	baseURL  string
	grpcAddr string
	secret   string
	project  string
	// databaseURL is the database the processes share.
	databaseURL string
	// start runs one more process and returns once it is ready, with the base URL
	// of the listener that answered.
	start func(t *testing.T, mode string) string
}

func startSplitStack(t *testing.T) splitStack {
	t.Helper()
	s, databaseURL := newDeployment(t)
	// The first process migrates the empty database.
	s.start(t, config.ModeAPI)
	s.start(t, config.ModeEngine)
	s.start(t, config.ModeGateway)
	s.createProject(t, databaseURL)
	return s
}

func (s splitStack) createProject(t *testing.T, databaseURL string) {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, store.New(pool).CreateProject(ctx, &domain.Project{ID: s.project, OrgID: "org-split", Name: "split"}))
}

// newDeployment returns a deployment with no process yet, and the database its
// processes will share.
func newDeployment(t *testing.T) (splitStack, string) {
	t.Helper()
	ctx := context.Background()
	env, err := testutil.SetupSharedTestEnv(ctx, "../../migrations", "cmdsplit")
	require.NoError(t, err)
	t.Cleanup(func() { env.Cleanup(context.Background()) })
	require.NoError(t, env.Redis.FlushAll(ctx))
	databaseURL := createEmptyDatabase(t, env.DB)

	httpPort, grpcPort := testutil.FreePort(t), testutil.FreePort(t)
	s := splitStack{
		databaseURL: databaseURL,
		baseURL:     "http://127.0.0.1:" + strconv.Itoa(httpPort),
		grpcAddr:    "127.0.0.1:" + strconv.Itoa(grpcPort),
		secret:      "split-mode-internal-secret-0123456789",
		project:     testutil.ID("project-split-" + uuid.Must(uuid.NewV7()).String()),
	}
	// One environment for every process, as one deployment has.
	for name, value := range map[string]string{
		"DATABASE_URL":                databaseURL,
		"REDIS_URL":                   fmt.Sprintf("redis://%s/%d", env.Redis.Addr, env.Redis.DB),
		"INTERNAL_SECRET":             s.secret,
		"JWT_SIGNING_KEY":             "split-mode-jwt-signing-key-0123456789",
		"ENCRYPTION_KEY":              "0123456789abcdef0123456789abcdef",
		"SECRET_ENCRYPTION_KEY":       "0123456789abcdef0123456789abcdef",
		"STRAIT_ENV":                  "development",
		"PORT":                        strconv.Itoa(httpPort),
		"GRPC_ENABLED":                "true",
		"GRPC_BIND_ADDR":              "127.0.0.1",
		"GRPC_PORT":                   strconv.Itoa(grpcPort),
		"GRPC_ALLOW_PLAINTEXT":        "true",
		"POLLER_INTERVAL":             "100ms",
		"DB_MAX_CONNS":                "20",
		"DB_MIN_CONNS":                "2",
		"LOG_LEVEL":                   "warn",
		"WORKER_DRAIN_TIMEOUT":        "10s",
		"RATE_LIMIT_REQUESTS":         "0",
		"TRIGGER_RATE_LIMIT_REQUESTS": "0",
	} {
		t.Setenv(name, value)
	}

	serveCtx, stop := context.WithCancel(ctx)
	processes := tasks.New(t)
	errs := make(chan error, 4)
	run := func(mode string) {
		processes.Go(func() {
			// A stop by cancellation is how a signal ends the process, and it is no failure.
			if err := runServe(serveCtx, mode); err != nil {
				errs <- fmt.Errorf("%s process: %w", mode, err)
			}
		})
	}
	t.Cleanup(func() {
		stop()
		processes.Wait()
		close(errs)
		for err := range errs {
			assert.NoError(t, err)
		}
	})

	waitFor := func(t *testing.T, url string) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			select {
			case err := <-errs:
				t.Fatalf("a process stopped during startup: %v", err)
			default:
			}
			resp, err := http.Get(url)
			if !assert.NoError(c, err) {
				return
			}
			_ = resp.Body.Close()
			assert.Equal(c, http.StatusOK, resp.StatusCode)
		}, 60*time.Second, 100*time.Millisecond)
	}
	s.start = func(t *testing.T, mode string) string {
		t.Helper()
		if mode == config.ModeAPI {
			run(mode)
			waitFor(t, s.baseURL+"/health/ready")
			return s.baseURL
		}
		port := strconv.Itoa(testutil.FreePort(t))
		t.Setenv("OPS_BIND_ADDR", "127.0.0.1")
		t.Setenv("OPS_PORT", port)
		run(mode)
		ops := "http://127.0.0.1:" + port
		waitFor(t, ops+"/readyz")
		return ops
	}
	return s, databaseURL
}

// createEmptyDatabase makes a database for the server to migrate itself, as a
// deployment does.
func createEmptyDatabase(t *testing.T, db *testutil.TestDB) string {
	t.Helper()
	ctx := context.Background()
	name := "strait_split_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err := db.Pool.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Pool.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
		assert.NoError(t, err)
	})
	u, err := url.Parse(db.ConnStr)
	require.NoError(t, err)
	u.Path = "/" + name
	return u.String()
}

// call sends one management request to the api process.
func (s splitStack) call(t *testing.T, method, path string, body, out any) int {
	t.Helper()
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		require.NoError(t, err)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, s.baseURL+path, bytes.NewReader(data))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Secret", s.secret)
	req.Header.Set("X-Project-Id", s.project)
	resp, err := (&http.Client{Transport: publicidtest.Transport{}}).Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	if out != nil && resp.StatusCode < http.StatusMultipleChoices {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(out))
	}
	return resp.StatusCode
}

// serveOneWorker connects a worker to the gateway's gRPC port, answers
// every assignment with success, and returns once the server acknowledged it.
func (s splitStack) serveOneWorker(t *testing.T, apiKey, queueName string) {
	t.Helper()
	conn, err := grpc.NewClient(s.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := workerv1.NewWorkerServiceClient(conn).StreamTasks(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+apiKey)))
	require.NoError(t, err)
	require.NoError(t, stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
		Registration: &workerv1.WorkerRegistration{
			WorkerId: "split-worker", Name: "split-worker", Queues: []string{queueName},
			SdkVersion: "test/1.0", SdkLanguage: "go", Hostname: "split-test",
			ProtocolVersion: protocol.Current().Protocol.Newest().String(),
			SlotsTotal:      1, SlotsAvailable: 1,
		},
	}}))
	ack, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, ack.GetAck())

	loop := tasks.New(t)
	loop.Go(func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				return
			}
			task := msg.GetTaskAssignment()
			if task == nil {
				continue
			}
			if err := stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{
				TaskResult: &workerv1.TaskResult{
					RunId: task.GetRunId(), Status: "success", OutputJson: []byte(`{"ok":true}`),
					AssignmentId: task.GetAssignmentId(), Attempt: task.GetAttempt(),
				},
			}}); err != nil {
				return
			}
		}
	})
	t.Cleanup(func() {
		cancel()
		loop.Wait()
		_ = conn.Close()
	})
}

// TestWRK170_SplitModeDispatchesWorkerRuns pins that a worker-mode run completes
// when api, engine and gateway run as separate processes: the worker's stream is
// in the gateway, so that process must dispatch to it.
func TestWRK170_SplitModeDispatchesWorkerRuns(t *testing.T) {
	startSplitStack(t).completesAWorkerRun(t)
}

// completesAWorkerRun creates a key and a job, connects a worker, triggers the job
// and waits until its run is completed.
func (s splitStack) completesAWorkerRun(t *testing.T) {
	t.Helper()
	var key struct {
		Key string `json:"key"`
	}
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v2/api-keys", map[string]any{
		"project_id": s.project, "name": "split-worker", "scopes": []string{"workers:connect"}, "expires_in_days": 1,
	}, &key))

	var job struct {
		ID string `json:"id"`
	}
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v2/jobs/", map[string]any{
		"project_id": s.project, "name": "split-job", "slug": "split-job",
		"dispatch_mode": "worker", "queue_name": "split-queue", "max_attempts": 1, "timeout_secs": 30,
	}, &job))

	s.serveOneWorker(t, key.Key, "split-queue")

	var run struct {
		ID string `json:"id"`
	}
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v2/jobs/"+job.ID+"/trigger",
		map[string]any{"payload": map[string]any{"n": 1}}, &run))

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var got struct {
			Status domain.RunStateName `json:"status"`
		}
		require.Equal(t, http.StatusOK, s.call(t, http.MethodGet, "/v2/runs/"+run.ID, nil, &got))
		assert.Equal(c, domain.RunStateCompleted, got.Status)
	}, 30*time.Second, 200*time.Millisecond)
}

// A gateway has no executor, so an engine keeps what a worker answers after its run was canceled.
func TestWRK087_SplitModeKeepsTheAnswerToACanceledRun(t *testing.T) {
	t.Setenv("WORKER_HEARTBEAT_TIMEOUT", "7s")
	t.Setenv("WORKER_DB_SYNC_INTERVAL", "6s")
	t.Setenv("WORKER_DISCONNECT_SWEEP_INTERVAL", "1s")
	s := startSplitStack(t)

	var key struct {
		Key string `json:"key"`
	}
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v2/api-keys", map[string]any{
		"project_id": s.project, "name": "late-worker", "scopes": []string{"workers:connect"}, "expires_in_days": 1,
	}, &key))
	var job, run struct {
		ID string `json:"id"`
	}
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v2/jobs/", map[string]any{
		"project_id": s.project, "name": "late-job", "slug": "late-job",
		"dispatch_mode": "worker", "queue_name": "late-queue", "max_attempts": 3, "timeout_secs": 60,
	}, &job))

	conn, err := grpc.NewClient(s.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	stream, err := workerv1.NewWorkerServiceClient(conn).StreamTasks(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+key.Key)))
	require.NoError(t, err)
	require.NoError(t, stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
		Registration: &workerv1.WorkerRegistration{
			WorkerId: "late-worker", Name: "late-worker", Queues: []string{"late-queue"},
			SdkVersion: "test/1.0", SdkLanguage: "go", Hostname: "split-test",
			ProtocolVersion: protocol.Current().Protocol.Newest().String(), SlotsTotal: 1, SlotsAvailable: 1,
		},
	}}))
	next := func(wanted func(*workerv1.ServerMessage) bool) *workerv1.ServerMessage {
		for {
			msg, err := stream.Recv()
			require.NoError(t, err)
			if wanted(msg) {
				return msg
			}
		}
	}
	next(func(m *workerv1.ServerMessage) bool { return m.GetConnected() != nil })
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v2/jobs/"+job.ID+"/trigger",
		map[string]any{"payload": map[string]any{"n": 1}}, &run))
	task := next(func(m *workerv1.ServerMessage) bool { return m.GetTaskAssignment() != nil }).GetTaskAssignment()
	require.Less(t, s.call(t, http.MethodPost, "/v2/runs/"+run.ID+"/cancel", nil, nil), http.StatusMultipleChoices)
	next(func(m *workerv1.ServerMessage) bool { return m.GetCancelTask() != nil })

	require.NoError(t, stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{
		TaskResult: &workerv1.TaskResult{
			RunId: task.GetRunId(), Status: "success", OutputJson: []byte(`{"charged":true}`),
			AssignmentId: task.GetAssignmentId(), Attempt: task.GetAttempt(), ClaimGeneration: task.GetClaimGeneration(),
		},
	}}))

	pool, err := pgxpool.New(ctx, s.databaseURL)
	require.NoError(t, err)
	defer pool.Close()
	var kept []byte
	require.Eventually(t, func() bool {
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT COALESCE(late_result, 'null') FROM run_attempts WHERE run_id = $1 AND attempt_number = 1`, run.ID).Scan(&kept))
		return string(kept) != "null"
	}, 20*time.Second, 100*time.Millisecond, "the late answer was dropped")
	assert.JSONEq(t, `{"status":"completed","result":{"charged":true}}`, string(kept))
	var got struct {
		Status domain.RunStateName `json:"status"`
	}
	require.Equal(t, http.StatusOK, s.call(t, http.MethodGet, "/v2/runs/"+run.ID, nil, &got))
	assert.Equal(t, domain.RunStateCanceled, got.Status, "a late answer does not move the run")
}

// The engine is the only process that claims runs, so it alone reports an executor and the backlog on
// its ops listener.
func TestOBS085_OnlyTheEngineReportsAnExecutor(t *testing.T) {
	s, _ := newDeployment(t)
	engine := s.start(t, config.ModeEngine)

	get := func(ops, path string) string {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, ops+path, nil)
		require.NoError(t, err)
		req.Header.Set("X-Internal-Secret", s.secret)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode, "%s: %s", path, body)
		return string(body)
	}

	// The executor's checks are in the next health sample.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ready := get(engine, "/readyz")
		assert.Contains(c, ready, `"worker_pool"`)
		assert.Contains(c, ready, `"queue_depth"`)

		metrics := get(engine, "/metrics")
		assert.Contains(c, metrics, "strait_worker_pool_running")
		assert.Contains(c, metrics, "strait_queue_depth{")
	}, 15*time.Second, 200*time.Millisecond)

	// The processes of this test share one metrics registry, so only one of them is asked for metrics.
	gateway := s.start(t, config.ModeGateway)
	assert.NotContains(t, get(gateway, "/readyz"), `"worker_pool"`)
}

// ownerLog records which process moved each run. Every process connects with its mode as the
// application name, so a trigger can tell who wrote.
const ownerLog = `
CREATE TABLE owner_log (run_id uuid, attempt int, claim bigint, moved_by text, what text);
CREATE FUNCTION log_run_owner() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
BEGIN
	IF TG_TABLE_NAME = 'runs' THEN
		INSERT INTO owner_log VALUES (NEW.id, NEW.attempt, NULL, current_setting('application_name'), OLD.state || ' to ' || NEW.state);
	ELSIF TG_OP = 'INSERT' THEN
		INSERT INTO owner_log VALUES (NEW.run_id, NEW.attempt_number, NEW.claim_generation, current_setting('application_name'), 'claim');
	ELSE
		INSERT INTO owner_log VALUES (NEW.run_id, NEW.attempt_number, NEW.claim_generation, current_setting('application_name'), 'end');
	END IF;
	RETURN NULL;
END $$;
CREATE TRIGGER log_run_owner AFTER UPDATE OF state ON runs FOR EACH ROW WHEN (OLD.state IS DISTINCT FROM NEW.state) EXECUTE FUNCTION log_run_owner();
CREATE TRIGGER log_attempt_claim AFTER INSERT ON run_attempts FOR EACH ROW EXECUTE FUNCTION log_run_owner();
CREATE TRIGGER log_attempt_end AFTER UPDATE OF outcome ON run_attempts FOR EACH ROW WHEN (OLD.outcome IS NULL AND NEW.outcome IS NOT NULL) EXECUTE FUNCTION log_run_owner();
GRANT INSERT ON owner_log TO PUBLIC;`

// wanderingWorker answers its tasks and changes gateway all the time. It reports what it still has
// when it connects again, as an SDK does.
type wanderingWorker struct {
	id    string
	addrs []string
	key   string

	mu   sync.Mutex
	runs map[string][]string
}

func (w *wanderingWorker) session(ctx context.Context, addr string, stay time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, stay)
	defer cancel()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	stream, err := workerv1.NewWorkerServiceClient(conn).StreamTasks(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+w.key)))
	if err != nil {
		return err
	}
	if err := stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
		Registration: &workerv1.WorkerRegistration{
			WorkerId: w.id, Name: w.id, Queues: []string{"owner-queue"}, SdkVersion: "test/1.0", SdkLanguage: "go", Hostname: "split-test",
			ProtocolVersion: protocol.Current().Protocol.Newest().String(), SlotsTotal: 4, SlotsAvailable: 4,
		},
	}}); err != nil {
		return err
	}
	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		task := msg.GetTaskAssignment()
		if task == nil {
			continue
		}
		w.mu.Lock()
		call := fmt.Sprintf("%s/%d", task.GetRunId(), task.GetAttempt())
		w.runs[call] = append(w.runs[call], task.GetAssignmentId())
		w.mu.Unlock()
		// Some streams end with the answer on the wire and some before it.
		time.Sleep(time.Duration(rand.IntN(120)) * time.Millisecond)
		if err := stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{
			TaskResult: &workerv1.TaskResult{
				RunId: task.GetRunId(), Status: "success", OutputJson: []byte(`{"ok":true}`),
				AssignmentId: task.GetAssignmentId(), Attempt: task.GetAttempt(),
			},
		}}); err != nil {
			return err
		}
	}
}

// TestWRK170_OneOwnerPerRun pins that the engine alone owns worker-mode runs: it claims them, it ends
// their attempts and it moves them, whatever happens to the streams in the gateways.
func TestWRK170_OneOwnerPerRun(t *testing.T) {
	s, databaseURL := newDeployment(t)
	as := func(name string) {
		u, err := url.Parse(databaseURL)
		require.NoError(t, err)
		query := u.Query()
		query.Set("application_name", name)
		u.RawQuery = query.Encode()
		t.Setenv("DATABASE_URL", u.String())
	}
	as("api")
	s.start(t, config.ModeAPI)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, ownerLog)
	require.NoError(t, err)
	require.NoError(t, store.New(pool).CreateProject(ctx, &domain.Project{ID: s.project, OrgID: "org-split", Name: "split"}))

	as("engine")
	s.start(t, config.ModeEngine)
	addrs := make([]string, 2)
	for i := range addrs {
		port := testutil.FreePort(t)
		addrs[i] = "127.0.0.1:" + strconv.Itoa(port)
		t.Setenv("GRPC_PORT", strconv.Itoa(port))
		as(fmt.Sprintf("gateway-%d", i+1))
		s.start(t, config.ModeGateway)
	}

	var key struct {
		Key string `json:"key"`
	}
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v2/api-keys", map[string]any{
		"project_id": s.project, "name": "owner-worker", "scopes": []string{"workers:connect"}, "expires_in_days": 1,
	}, &key))
	var job struct {
		ID string `json:"id"`
	}
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v2/jobs/", map[string]any{
		"project_id": s.project, "name": "owner-job", "slug": "owner-job",
		"dispatch_mode": "worker", "queue_name": "owner-queue", "max_attempts": 10, "timeout_secs": 30,
		"retry_strategy": "fixed", "retry_delays_secs": []int{1},
	}, &job))

	workerCtx, stopWorkers := context.WithCancel(ctx)
	loops := tasks.New(t)
	t.Cleanup(func() { stopWorkers(); loops.Wait() })
	workers := make([]*wanderingWorker, 4)
	for i := range workers {
		w := &wanderingWorker{id: fmt.Sprintf("owner-%d", i), addrs: addrs, key: key.Key, runs: map[string][]string{}}
		workers[i] = w
		loops.Go(func() {
			for n := i; workerCtx.Err() == nil; n++ {
				_ = w.session(workerCtx, w.addrs[n%len(w.addrs)], time.Duration(150+rand.IntN(450))*time.Millisecond)
			}
		})
	}

	const total = 80
	ids := make([]string, total)
	for i := range ids {
		var run struct {
			ID string `json:"id"`
		}
		require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v2/jobs/"+job.ID+"/trigger",
			map[string]any{"payload": map[string]any{"n": i}}, &run))
		ids[i] = run.ID
		time.Sleep(20 * time.Millisecond)
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var completed int
		assert.NoError(c, pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE id = ANY ($1::uuid[]) AND state = 'completed'`, ids).Scan(&completed))
		assert.Equal(c, total, completed)
	}, 90*time.Second, 200*time.Millisecond)

	rows, err := pool.Query(ctx, `SELECT moved_by, what, count(*) FROM owner_log GROUP BY 1, 2 ORDER BY 1, 2`)
	require.NoError(t, err)
	movers := map[string]bool{}
	var moves []string
	for rows.Next() {
		var by, what string
		var n int
		require.NoError(t, rows.Scan(&by, &what, &n))
		movers[by] = true
		moves = append(moves, fmt.Sprintf("%s: %s %d", by, what, n))
	}
	require.NoError(t, rows.Err())
	t.Log(strings.Join(moves, "; "))
	assert.Equal(t, map[string]bool{"engine": true}, movers, "only the engine claims, ends and moves runs")

	var twice int
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT count(*) FROM (SELECT 1 FROM owner_log WHERE what IN ('claim', 'end') GROUP BY run_id, attempt, what HAVING count(*) > 1)`).Scan(&twice))
	assert.Zero(t, twice, "an attempt is claimed once and ends once")

	calls := map[string][]string{}
	for _, w := range workers {
		w.mu.Lock()
		for call, assignments := range w.runs {
			calls[call] = append(calls[call], assignments...)
		}
		w.mu.Unlock()
	}
	assert.GreaterOrEqual(t, len(calls), total)
	for call, assignments := range calls {
		assert.Len(t, assignments, 1, "an attempt reaches one worker: %s", call)
	}
	var retried int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE id = ANY ($1::uuid[]) AND attempt > 1`, ids).Scan(&retried))
	t.Logf("%d of %d runs were retried", retried, total)
	assert.Positive(t, retried, "no stream ended with a task, so the test proved nothing")
}
