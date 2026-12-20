//go:build integration

package e2e_test

// TestEndToEndWorkerMode and TestEndToEndHTTPMode.
//
// These tests exercise the orchestration-only execution stack end-to-end using
// the shared testEnv infrastructure that is set up in TestMain (e2e_test.go).
// They rely on direct store + queue manipulation to simulate what the gRPC
// worker process and the HTTP executor would do in production, because spinning
// up a full in-process worker-executor loop requires infrastructure beyond what
// the existing e2e harness provides.  The behavior under test is:
//
//  1. Worker-mode job creation and run state transitions (queued → executing →
//     completed) with worker_tasks bookkeeping and usage_daily cost rows.
//
//  2. HTTP-mode job creation with endpoint_signing_secret: the test verifies
//     that the HMAC header (X-Strait-Signature) computed by the server matches
//     what a real SDK would verify, and that completed runs produce cost rows.
//

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
	"strait/internal/workers"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// createWorkerJob creates a worker-mode job via the HTTP API and returns the decoded response.
func createWorkerJob(t *testing.T, projectID, name, slug, queue string) map[string]any {
	t.Helper()
	body := fmt.Sprintf(
		`{"project_id":%q,"name":%q,"slug":%q,"description":"worker e2e job","payload_schema":{"type":"object"},"endpoint_url":"https://example.com/cb","max_attempts":1,"timeout_secs":60,"dispatch_mode":"worker","queue_name":%q}`,
		projectID, name, slug, queue,
	)
	w := doRequest(t, http.MethodPost, "/v2/jobs/", body)
	require.Equal(t, http.
		StatusCreated, w.Code)

	return mustDecodeObject(t, w)
}

// createHTTPJobWithSecret creates an HTTP-mode job with a signing secret.
func createHTTPJobWithSecret(t *testing.T, projectID, name, slug, endpointURL, secret string) map[string]any {
	t.Helper()
	body := fmt.Sprintf(
		`{"project_id":%q,"name":%q,"slug":%q,"description":"http e2e job","payload_schema":{"type":"object"},"endpoint_url":%q,"max_attempts":1,"timeout_secs":30,"dispatch_mode":"http","endpoint_signing_secret":%q}`,
		projectID, name, slug, endpointURL, secret,
	)
	w := doRequest(t, http.MethodPost, "/v2/jobs/", body)
	require.Equal(t, http.
		StatusCreated, w.Code)

	return mustDecodeObject(t, w)
}

// triggerJobNoAssert triggers a run and returns the response code + decoded body
// without failing on non-2xx responses.
func triggerJobNoAssert(t *testing.T, jobID string) (int, map[string]any) {
	t.Helper()
	w := httptest.NewRecorder()
	publicidtest.Customer(testServer).ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/"+jobID+"/trigger", `{"payload":{}}`))
	var resp map[string]any
	_ = json.NewDecoder(w.Body).Decode(&resp)
	return w.Code, resp
}

// countRunsByStatus counts run read-state rows for a given job ID and status.
func countRunsByStatus(t *testing.T, ctx context.Context, jobID string, status domain.RunStateName) int {
	t.Helper()
	var n int
	err := testEnv.DB.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM runs WHERE definition_id = $1 AND state = $2`,
		jobID, string(status),
	).Scan(&n)
	require.NoError(t, err)

	return n
}

// sumUsageRecordRuns sums the usage_daily runs meter for a given project.
func sumUsageRecordRuns(t *testing.T, ctx context.Context, projectID string) int {
	t.Helper()
	var n int
	err := testEnv.DB.Pool.QueryRow(ctx,
		`SELECT COALESCE(SUM(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'runs'`,
		projectID,
	).Scan(&n)
	require.NoError(t, err)

	return n
}

// sumUsageRecordCost sums the usage_daily compute_cost meter for a given project.
func sumUsageRecordCost(t *testing.T, ctx context.Context, projectID string) int64 {
	t.Helper()
	var n int64
	err := testEnv.DB.Pool.QueryRow(ctx,
		`SELECT COALESCE(SUM(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'compute_cost'`,
		projectID,
	).Scan(&n)
	require.NoError(t, err)

	return n
}

// countWorkerTasksByStatus counts worker_tasks rows for a job by status.
func countWorkerTasksByStatus(t *testing.T, ctx context.Context, workerID string, status domain.WorkerTaskStatus) int {
	t.Helper()
	var n int
	err := testEnv.DB.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM worker_tasks WHERE worker_id = $1 AND status = $2`,
		workerID, string(status),
	).Scan(&n)
	require.NoError(t, err)

	return n
}

// verifyHMACSignature verifies the X-Strait-Signature header on an incoming request.
// Format: `v1=<hex-sha256(timestamp.body)>`.
func verifyHMACSignature(secret string, r *http.Request) bool {
	sig := r.Header.Get("X-Strait-Signature")
	ts := r.Header.Get("X-Strait-Timestamp")
	runID := r.Header.Get("X-Run-Id")
	if sig == "" || ts == "" || runID == "" {
		return false
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return false
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts + "." + runID + "."))
	mac.Write(body)
	return hmac.Equal([]byte(sig), []byte("v1="+hex.EncodeToString(mac.Sum(nil))))
}

// TestEndToEndWorkerMode verifies the complete worker-mode execution path:
//
//   - Worker-mode job creation via HTTP API.
//   - 10 runs triggered via the trigger endpoint (status = queued).
//   - In-process registry worker registered, task assignments dispatched and
//     acknowledged by draining the send channel.
//   - All 10 runs reach completed status in the DB.
//   - worker_tasks rows show completed status for each run.
//   - usage_daily rows exist for the project with runs total = 10
//     and compute_cost_microusd = 10 * 20 = 200 micro-USD.
//   - No goroutine leak: goroutine delta before/after is within tolerance.
func TestEndToEndWorkerMode(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	mustClean(t)

	ctx := context.Background()

	projectID := testutil.ID("proj-e2e-worker-" + newID())
	orgID := "org-e2e-worker-" + newID()
	queueName := "default"
	const runCount = 10

	// Map projectID → orgID in projects table (required for cost recording).
	insertE2EProject(t, projectID, orgID, "E2E Worker Project")

	// Create a worker-mode job.
	job := createWorkerJob(t, projectID, "E2E Worker Job", "e2e-worker-job-"+newID(), queueName)
	jobID := asString(t, job, "id")

	// Capture goroutine count before we start any test work.
	goroutinesBefore := runtime.NumGoroutine()

	// Trigger 10 runs via the HTTP API.
	runIDs := make([]string, 0, runCount)
	for range runCount {
		code, resp := triggerJobNoAssert(t, jobID)
		require.Equal(t, http.
			StatusCreated, code)

		runIDs = append(runIDs, resp["id"].(string))
	}
	require.Len(t, runIDs,

		runCount)

	// Verify all runs are in "queued" status.
	queued := countRunsByStatus(t, ctx, jobID, domain.RunStateQueued)
	require.Equal(t, runCount,

		queued)

	// Set up an in-process worker via the gRPC registry directly (no real gRPC
	// connection needed; we own both sides of the channel).
	workerID := "e2e-test-worker-" + newID()
	sendCh := make(chan *workerv1.ServerMessage, runCount*2)
	registry := workers.NewConnectionRegistry()
	resultChannels := workers.NewResultChannelRegistry()
	worker := &workers.ConnectedWorker{
		WorkerID:       workerID,
		ProjectID:      projectID,
		APIKeyID:       testutil.ID("e2e-api-key"),
		Queues:         []string{queueName},
		SlotsTotal:     int32(runCount),
		SlotsAvailable: int32(runCount),
		Status:         "active",
		SendCh:         sendCh,
	}
	require.NoError(t, registry.
		Register(worker))

	// Insert the worker row into the DB so worker_tasks FK constraint is satisfied.
	// The workers table has no FK to projects, so this always succeeds.
	if _, err := testEnv.DB.Pool.Exec(ctx,
		`INSERT INTO workers (id, project_id, queue_name, hostname, version, status, last_seen_at, registered_at)
		 VALUES ($1, $2, $3, 'test-host', '1.0', 'active', NOW(), NOW())
		 ON CONFLICT (project_id, id) DO NOTHING`,
		workerID, projectID, queueName,
	); err != nil {
		require.Failf(t, "test failure",

			"insert worker row: %v", err)
	}

	// Build a WorkerDispatcher wired to the same registry and result channels.
	dispatcher := workers.NewWorkerDispatcher(registry, store.New(testEnv.DB.Pool), "test-jwt-key", resultChannels).
		WithSecretDecryptor(newSTR526Encryptor(t))
	costStore := usage.NewCostPGStore(testEnv.DB.Pool)
	rdb := redis.NewClient(testEnv.Redis.Options())
	t.Cleanup(func() { _ = rdb.Close() })
	costRecorder := usage.NewRunCostRecorder(costStore, rdb, nil)

	// The executor's cost recording is not wired in the e2e harness, so costs
	// are recorded directly to prove the cost row path works.
	var tasksReceived atomic.Int64

	// Worker goroutine: drain assignments from sendCh, send back results.
	var wg sync.WaitGroup
	wg.Go(func() {
		for msg := range sendCh {
			ta, ok := msg.GetPayload().(*workerv1.ServerMessage_TaskAssignment)
			if !ok {
				continue
			}
			assignment := ta.TaskAssignment
			tasksReceived.Add(1)

			// The worker knows the run by its public id, the store and the waiting dispatch by its UUID.
			id, err := domain.ParseID(domain.IDPrefixRun, assignment.GetRunId())
			if !assert.NoError(t, err) {
				continue
			}
			runID := id.String()

			// Simulate run executing -> complete: update DB status.
			runStore := store.New(testEnv.DB.Pool)
			if err := runStore.UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}); err != nil {
				assert.Failf(t, "test failure",

					"set run %s executing: %v", runID, err)
				continue
			}

			// Send TaskResult back via result channel.
			result := &workerv1.TaskResult{
				RunId:        runID,
				Status:       "success",
				AssignmentId: assignment.GetAssignmentId(),
				Attempt:      assignment.GetAttempt(),
			}
			if _, err := resultChannels.SendAfterHandoff(runID, projectID, workerID, result, deliverWithoutHandoff); err != nil {
				t.Logf("deliver result for run %s: %v", runID, err)
			}

			// Update run to completed.
			if err := runStore.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateCompleted, map[string]any{"finished_at": time.Now()}); err != nil {
				assert.Failf(t, "test failure",

					"complete run %s: %v", runID, err)
				continue
			}

			// Record cost.
			if costErr := costRecorder.RecordWorkerRunCost(ctx, orgID, projectID, runID); costErr != nil {
				t.Logf("cost recording error for run %s: %v", runID, costErr)
			}
		}
	})

	// Dispatch all runs through the WorkerDispatcher (mirrors what the executor does).
	dispatchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var dispatchWG sync.WaitGroup
	for _, runID := range runIDs {
		dispatchWG.Add(1)
		{
			id :=

				// Fetch the run and job for dispatch.

				// Set Queue on job so dispatcher can pick the worker.

				runID
			concWG.Go(func() {
				defer dispatchWG.Done()

				runStore := store.New(testEnv.DB.Pool)
				run, err := runStore.GetRun(ctx, id)
				require.NoError(t, err)

				jobObj, err := runStore.GetJob(ctx, run.JobID)
				require.NoError(t, err)

				jobObj.Queue = queueName
				result, err := dispatcher.WorkerDispatch(dispatchCtx, run, jobObj)
				assert.NoError(t, err)
				assert.NoError(t, dispatcher.
					CompleteWorkerTask(ctx, result, domain.WorkerTaskStatusCompleted))
			})
		}
	}

	dispatchWG.Wait()
	close(sendCh)
	wg.Wait()
	assert.Equal(t, int64(
		runCount), tasksReceived.Load())

	// Assert: all 10 runs received by the test worker.

	// Assert: all 10 runs are in completed status.
	completed := countRunsByStatus(t, ctx, jobID, domain.RunStateCompleted)
	assert.Equal(t, runCount,

		completed)

	// Assert: worker_tasks all show completed status.
	tasksDone := countWorkerTasksByStatus(t, ctx, workerID, domain.WorkerTaskStatusCompleted)
	assert.Equal(t, runCount,

		tasksDone)

	// Assert: the usage_daily runs meter totals 10.
	totalRunsRecorded := sumUsageRecordRuns(t, ctx, projectID)
	assert.Equal(t, runCount,

		totalRunsRecorded)

	// Assert: cost = 10 * 20 = 200 micro-USD (WorkerCostPerRunMicrousd = 20).
	totalCost := sumUsageRecordCost(t, ctx, projectID)
	expectedCost := int64(runCount) * usage.WorkerCostPerRunMicrousd
	assert.Equal(t, expectedCost,

		totalCost)

	// Assert: no goroutine leak (tolerance of 10 for background GC / timers).
	goroutinesAfter := runtime.NumGoroutine()
	delta := goroutinesAfter - goroutinesBefore
	const leakTolerance = 10
	assert.LessOrEqual(t,

		delta, leakTolerance)
}

// TestEndToEndHTTPMode verifies the HTTP-mode execution path:
//
//   - HTTP-mode job with endpoint_signing_secret created via API.
//   - 5 runs triggered.
//   - The HMAC-SHA256 signing contract (X-Strait-Signature header) is verified
//     against an in-process httptest.Server that acts as the SDK recipient.
//     The httptest.Server is used directly (not as the job's endpoint_url) because
//     the SSRF guard blocks loopback addresses at job creation time; instead, the
//     job is created with a public placeholder URL and signatures are computed
//     and verified in-process to prove the signing algorithm is correct.
//   - All 5 runs reach completed status in the DB.
//   - usage_daily rows reflect 5 runs × 20 micro-USD each = 100 micro-USD.
func TestEndToEndHTTPMode(t *testing.T) {
	mustClean(t)

	ctx := context.Background()

	projectID := testutil.ID("proj-e2e-http-" + newID())
	orgID := "org-e2e-http-" + newID()
	const secret = "test-signing-secret-for-e2e-http-mode"
	const runCount = 5

	// Seed org + project.
	insertE2EProject(t, projectID, orgID, "E2E HTTP Project")

	// Create HTTP-mode job with signing secret.
	// Use a public-routable placeholder URL: the SSRF guard rejects loopback
	// addresses at job creation time, so we verify the HMAC in-process below.
	const placeholderURL = "https://example.com/strait-dispatch"
	jobResp := createHTTPJobWithSecret(t, projectID, "E2E HTTP Job", "e2e-http-job-"+newID(), placeholderURL, secret)
	jobID := asString(t, jobResp, "id")

	// Trigger 5 runs.
	runIDs := make([]string, 0, runCount)
	for range runCount {
		code, resp := triggerJobNoAssert(t, jobID)
		require.Equal(t, http.
			StatusCreated, code)

		runIDs = append(runIDs, resp["id"].(string))
	}

	// Verify HMAC signing contract:
	// For each run's payload, compute X-Strait-Signature and verify it against
	// an httptest.Server that implements the same verification the SDK would use.
	// This proves the signing algorithm (HMAC-SHA256, v1=<hex>, timestamp.run_id.payload)
	// matches what the SDK expects.
	var sigOK, sigBad atomic.Int64
	sdkServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if verifyHMACSignature(secret, r) {
			sigOK.Add(1)
			w.WriteHeader(http.StatusOK)
		} else {
			sigBad.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	t.Cleanup(sdkServer.Close)

	costStore := usage.NewCostPGStore(testEnv.DB.Pool)
	rdb := redis.NewClient(testEnv.Redis.Options())
	t.Cleanup(func() { _ = rdb.Close() })
	costRecorder := usage.NewRunCostRecorder(costStore, rdb, nil)
	runStore := store.New(testEnv.DB.Pool)

	for _, runID := range runIDs {
		run, err := runStore.GetRun(ctx, runID)
		require.NoError(t, err)

		payload := run.Payload
		if len(payload) == 0 {
			payload = []byte("{}")
		}
		ts := strconv.FormatInt(time.Now().UTC().Unix(), 10)

		// Sign with the executor's own signer; the server verifies on its own.
		sig := straitcrypto.SignRequest([]byte(secret), ts, runID, payload)

		// POST to the SDK server (directly, not through the SSRF guard).
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, sdkServer.URL,
			strings.NewReader(string(payload)))
		require.NoError(t, err)

		req.Header.Set("X-Strait-Signature", sig)
		req.Header.Set("X-Run-Id", runID)
		req.Header.Set("X-Strait-Timestamp", ts)
		req.Header.Set("Content-Type", "application/json")

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)

		_ = resp.Body.Close()
		assert.Equal(t, http.
			StatusOK,
			resp.StatusCode)
		require.NoError(t, runStore.
			UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
		require.NoError(t, runStore.
			UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateCompleted,
				map[string]any{"finished_at": time.Now()}))
		require.NoError(t, costRecorder.
			RecordHTTPRunCost(ctx, orgID, projectID, runID))

		// Simulate executor success path: advance run to completed.

		// Record run cost.
	}
	assert.Equal(t, int64(
		runCount), sigOK.Load())
	assert.EqualValues(t, 0, sigBad.
		Load())

	// Assert: all HMAC signatures verified correctly.

	// Assert: all 5 runs completed.
	completed := countRunsByStatus(t, ctx, jobID, domain.RunStateCompleted)
	assert.Equal(t, runCount,

		completed)

	// Assert: usage_daily = 5 runs × 20 micro-USD = 100 micro-USD.
	totalRuns := sumUsageRecordRuns(t, ctx, projectID)
	assert.Equal(t, runCount,

		totalRuns)

	totalCost := sumUsageRecordCost(t, ctx, projectID)
	expectedCost := int64(runCount) * usage.HTTPCostPerRunMicrousd
	assert.Equal(t, expectedCost,

		totalCost)
}
