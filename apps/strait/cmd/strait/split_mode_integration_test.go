//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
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
	// start runs one more process and returns once it is ready, with the base URL
	// of the listener that answered.
	start func(t *testing.T, mode string) string
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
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

	httpPort, grpcPort := freeTCPPort(t), freeTCPPort(t)
	s := splitStack{
		baseURL:  "http://127.0.0.1:" + strconv.Itoa(httpPort),
		grpcAddr: "127.0.0.1:" + strconv.Itoa(grpcPort),
		secret:   "split-mode-internal-secret-0123456789",
		project:  testutil.ID("project-split-" + uuid.Must(uuid.NewV7()).String()),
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
	var processes conc.WaitGroup
	errs := make(chan error, 4)
	run := func(mode string) {
		processes.Go(func() {
			// A stop by cancellation is how a signal ends the process.
			if err := runServe(serveCtx, mode); err != nil && !errors.Is(err, context.Canceled) {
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
		port := strconv.Itoa(freeTCPPort(t))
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
	resp, err := http.DefaultClient.Do(req)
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

	var loop conc.WaitGroup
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
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v1/api-keys", map[string]any{
		"project_id": s.project, "name": "split-worker", "scopes": []string{"workers:connect"}, "expires_in_days": 1,
	}, &key))

	var job struct {
		ID string `json:"id"`
	}
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v1/jobs/", map[string]any{
		"project_id": s.project, "name": "split-job", "slug": "split-job",
		"execution_mode": "worker", "queue_name": "split-queue", "max_attempts": 1, "timeout_secs": 30,
	}, &job))

	s.serveOneWorker(t, key.Key, "split-queue")

	var run struct {
		ID string `json:"id"`
	}
	require.Equal(t, http.StatusCreated, s.call(t, http.MethodPost, "/v1/jobs/"+job.ID+"/trigger",
		map[string]any{"payload": map[string]any{"n": 1}}, &run))

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var got struct {
			Status domain.RunStateName `json:"status"`
		}
		require.Equal(t, http.StatusOK, s.call(t, http.MethodGet, "/v1/runs/"+run.ID, nil, &got))
		assert.Equal(c, domain.RunStateCompleted, got.Status)
	}, 30*time.Second, 200*time.Millisecond)
}

// A gateway runs the executor of the worker-mode runs it dispatches, so it
// reports that executor and the backlog as an engine does, on its ops listener.
func TestOBS085_GatewayReportsItsExecutor(t *testing.T) {
	s, _ := newDeployment(t)
	ops := s.start(t, config.ModeGateway)

	get := func(path string) string {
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
		ready := get("/readyz")
		assert.Contains(c, ready, `"worker_pool"`)
		assert.Contains(c, ready, `"queue_depth"`)

		metrics := get("/metrics")
		assert.Contains(c, metrics, "strait_worker_pool_running")
		assert.Contains(c, metrics, "strait_queue_depth{")
	}, 15*time.Second, 200*time.Millisecond)
}
