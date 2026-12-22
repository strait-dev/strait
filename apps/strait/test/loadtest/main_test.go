//go:build loadtest && integration

package loadtest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// Globals

var (
	testEnv   *testutil.TestEnv
	testStore *store.Queries
	testQueue *queue.PgQueQueue
	load      *harness
	baseURL   string
	cfg       loadCfg
)

// testProject is the project of the running test. Every management request names
// it in X-Project-Id, as the dashboard does. The tests do not run in parallel.
var testProject string

// httpClient is used for seeding data via HTTP.
var httpClient = &http.Client{Timeout: 30 * time.Second, Transport: publicidtest.Transport{}}

// Configuration (overridable via env vars)

type loadCfg struct {
	// Baseline mode: fixed-rate SLA validation.
	BaselineRate     int
	BaselineDuration time.Duration

	// Stress mode: high-rate throughput ceiling discovery.
	StressRate     int
	StressWorkers  uint64
	StressDuration time.Duration

	// Spike mode: ramp-up to discover degradation point.
	SpikeStartRate int
	SpikeSlope     int
	SpikeDuration  time.Duration

	// SLA thresholds (generous defaults for CI).
	MaxP95         time.Duration
	MaxP99         time.Duration
	MinSuccessRate float64
}

func loadCfgFromEnv() loadCfg {
	return loadCfg{
		BaselineRate:     envInt("LOADTEST_BASELINE_RATE", 100),
		BaselineDuration: envDuration("LOADTEST_BASELINE_DURATION", 10*time.Second),
		StressRate:       envInt("LOADTEST_STRESS_RATE", 5000),
		StressWorkers:    uint64(envInt("LOADTEST_STRESS_WORKERS", 50)),
		StressDuration:   envDuration("LOADTEST_STRESS_DURATION", 15*time.Second),
		SpikeStartRate:   envInt("LOADTEST_SPIKE_START_RATE", 10),
		SpikeSlope:       envInt("LOADTEST_SPIKE_SLOPE", 30),
		SpikeDuration:    envDuration("LOADTEST_SPIKE_DURATION", 20*time.Second),
		MaxP95:           envDuration("LOADTEST_MAX_P95", 500*time.Millisecond),
		MaxP99:           envDuration("LOADTEST_MAX_P99", 1*time.Second),
		MinSuccessRate:   envFloat("LOADTEST_MIN_SUCCESS_RATE", 0.95),
	}
}

// TestMain

func TestMain(m *testing.M) {
	cfg = loadCfgFromEnv()
	ctx := context.Background()

	var err error
	testEnv, err = testutil.SetupTestEnv(ctx, "../../migrations")
	if err != nil {
		log.Fatalf("loadtest: setup test env: %v", err)
	}

	testStore = store.New(testEnv.DB.Pool)
	testStore.SetSecretEncryptionKey(testEncryptionKey)
	testQueue = queue.NewPgQueQueue(testEnv.DB.Pool, queue.NewPostgresRunWriter(testEnv.DB.Pool), queue.PgQueConfig{})
	tickerCtx, cancelTicker := context.WithCancel(ctx)
	go testQueue.RunTicker(tickerCtx)

	load, err = newHarness(ctx)
	if err != nil {
		log.Fatalf("loadtest: setup harness: %v", err)
	}
	if err := load.start(); err != nil {
		log.Fatalf("loadtest: start server: %v", err)
	}

	code := m.Run()

	cancelTicker()
	load.close()
	removeP0Binary()
	testEnv.Cleanup(ctx)
	os.Exit(code)
}

// Attack mode helpers

type attackOption func(*attackSettings)

type attackSettings struct {
	rate     int
	workers  uint64
	duration time.Duration
}

// WithRate overrides the default request rate.
func withRate(r int) attackOption { return func(s *attackSettings) { s.rate = r } }

// WithWorkers overrides the default worker count.
func withWorkers(w uint64) attackOption { return func(s *attackSettings) { s.workers = w } }

// WithDuration overrides the default attack duration.
func withDuration(d time.Duration) attackOption { return func(s *attackSettings) { s.duration = d } }

// runBaseline runs a fixed-rate attack for SLA validation.
// Asserts latencies stay within configured thresholds at a sustained rate.
func runBaseline(t *testing.T, name string, tgt vegeta.Targeter, opts ...attackOption) vegeta.Metrics {
	t.Helper()
	s := attackSettings{rate: cfg.BaselineRate, duration: cfg.BaselineDuration, workers: 10}
	for _, o := range opts {
		o(&s)
	}
	pacer := vegeta.ConstantPacer{Freq: s.rate, Per: time.Second}
	return doAttack(t, name+"/baseline", tgt, pacer, s.duration, s.workers)
}

// runStress runs a high-rate attack to discover throughput ceiling.
// Workers become the bottleneck: measures max achievable throughput.
func runStress(t *testing.T, name string, tgt vegeta.Targeter, opts ...attackOption) vegeta.Metrics {
	t.Helper()
	s := attackSettings{rate: cfg.StressRate, workers: cfg.StressWorkers, duration: cfg.StressDuration}
	for _, o := range opts {
		o(&s)
	}
	pacer := vegeta.ConstantPacer{Freq: s.rate, Per: time.Second}
	return doAttack(t, name+"/stress", tgt, pacer, s.duration, s.workers)
}

// runSpike runs a linearly ramping attack to find the degradation point.
func runSpike(t *testing.T, name string, tgt vegeta.Targeter, opts ...attackOption) vegeta.Metrics {
	t.Helper()
	s := attackSettings{workers: cfg.StressWorkers, duration: cfg.SpikeDuration}
	for _, o := range opts {
		o(&s)
	}
	pacer := vegeta.LinearPacer{
		StartAt: vegeta.Rate{Freq: cfg.SpikeStartRate, Per: time.Second},
		Slope:   float64(cfg.SpikeSlope),
	}
	return doAttack(t, name+"/spike", tgt, pacer, s.duration, s.workers)
}

// publicTarget is a target that names ids as the database holds them, with public ids. A target that is no request is
// left for the attack to report.
func publicTarget(target vegeta.Target) vegeta.Target {
	req, err := target.Request()
	if err != nil {
		return target
	}
	req = publicidtest.Request(req)
	target.URL, target.Header = req.URL.String(), req.Header
	if req.Body != nil {
		if body, err := io.ReadAll(req.Body); err == nil {
			target.Body = body
		}
	}
	return target
}

func publicTargeter(next vegeta.Targeter) vegeta.Targeter {
	return func(target *vegeta.Target) error {
		if err := next(target); err != nil {
			return err
		}
		*target = publicTarget(*target)
		return nil
	}
}

// doAttack executes a Vegeta attack and collects metrics.
func doAttack(t *testing.T, name string, tgt vegeta.Targeter, pacer vegeta.Pacer, dur time.Duration, workers uint64) vegeta.Metrics {
	t.Helper()
	atk := vegeta.NewAttacker(
		vegeta.Workers(workers),
		vegeta.MaxWorkers(workers),
		vegeta.Timeout(30*time.Second),
	)

	var m vegeta.Metrics
	logged := map[uint16]bool{}
	for res := range atk.Attack(publicTargeter(tgt), pacer, dur, name) {
		m.Add(res)
		// A status code alone does not say why a request failed, so keep one
		// request and body for each.
		if (res.Code >= 400 || res.Code == 0) && !logged[res.Code] {
			logged[res.Code] = true
			t.Logf("  first %d:  %s %s: %s", res.Code, res.Method, strings.TrimPrefix(res.URL, baseURL), snippet(res.Body, res.Error))
		}
	}
	m.Close()
	logMetrics(t, name, m)
	return m
}

// snippet is the response body, or the transport error when there is none, cut
// short enough for a log line.
func snippet(body []byte, fallback string) string {
	text := strings.TrimSpace(string(body))
	if text == "" {
		text = fallback
	}
	return text[:min(len(text), 300)]
}

// Assertions

// assertLatencySLA checks p95 and p99 against configured SLA thresholds.
func assertLatencySLA(t *testing.T, m vegeta.Metrics) {
	t.Helper()
	assert.LessOrEqual(
		t, m.Latencies.
			P95,
		cfg.MaxP95)
	assert.LessOrEqual(
		t, m.Latencies.
			P99,
		cfg.MaxP99)
}

// assertSuccessRate checks that the success ratio meets the minimum.
func assertSuccessRate(t *testing.T, m vegeta.Metrics, minRate float64) {
	t.Helper()
	assert.GreaterOrEqual(t, m.Success,
		minRate,
	)
}

// assertStatusCodes checks that only the specified status codes appear.
func assertStatusCodes(t *testing.T, m vegeta.Metrics, allowed ...string) {
	t.Helper()
	allowedSet := make(map[string]bool, len(allowed))
	for _, c := range allowed {
		allowedSet[c] = true
	}
	for code := range m.StatusCodes {
		assert.True(t, allowedSet[code])
	}
}

// servedPerSecond is the least a server shedding load still has to serve.
const servedPerSecond = 5

// assertAdmittedSuccessRate is assertSuccessRate for a load past what the server
// can take, where database admission control sheds the excess with 429. The rate
// is over the requests the server admitted, and it must have kept serving.
func assertAdmittedSuccessRate(t *testing.T, m vegeta.Metrics, minRate float64) {
	t.Helper()
	served := 0
	for code, n := range m.StatusCodes {
		if strings.HasPrefix(code, "2") {
			served += n
		}
	}
	require.GreaterOrEqual(t, float64(served), servedPerSecond*m.Duration.Seconds(), "requests served")
	admitted := int(m.Requests) - m.StatusCodes["429"]
	assert.GreaterOrEqual(t, float64(served)/float64(admitted), minRate, "success of admitted requests")
}

// assertNoServerErrors checks that no 5xx responses were received.
func assertNoServerErrors(t *testing.T, m vegeta.Metrics) {
	t.Helper()
	for code := range m.StatusCodes {
		assert.False(t, code != "" && code[0] == '5')
	}
}

// logMetrics prints key metrics for debugging and CI visibility.
func logMetrics(t *testing.T, name string, m vegeta.Metrics) {
	t.Helper()
	t.Logf("--- %s ---", name)
	t.Logf("  requests:   %d", m.Requests)
	t.Logf("  rate:       %.2f rps", m.Rate)
	t.Logf("  throughput: %.2f rps (successful)", m.Throughput)
	t.Logf("  success:    %.4f (%.2f%%)", m.Success, m.Success*100)
	t.Logf("  latencies:  p50=%v p95=%v p99=%v max=%v",
		m.Latencies.P50, m.Latencies.P95, m.Latencies.P99, m.Latencies.Max)

	if len(m.StatusCodes) > 0 {
		parts := make([]string, 0, len(m.StatusCodes))
		for code, count := range m.StatusCodes {
			parts = append(parts, fmt.Sprintf("%s:%d", code, count))
		}
		t.Logf("  codes:      %s", strings.Join(parts, " "))
	}

	if len(m.Errors) > 0 {
		maxShow := min(len(m.Errors), 5)
		for _, e := range m.Errors[:maxShow] {
			t.Logf("  error:      %s", e)
		}
		if len(m.Errors) > 5 {
			t.Logf("  ... and %d more errors", len(m.Errors)-5)
		}
	}
}

// Targeter factories

// internalHeader authenticates a request with the management secret in the
// project of the running test.
func internalHeader() http.Header {
	return http.Header{
		"X-Internal-Secret": []string{internalSecret},
		"X-Project-Id":      []string{testProject},
		"Content-Type":      []string{"application/json"},
	}
}

// newTargeter creates a Vegeta targeter for management API requests.
func newTargeter(method, path string, bodyFn func() []byte) vegeta.Targeter {
	return func(tgt *vegeta.Target) error {
		tgt.Method = method
		tgt.URL = baseURL + path
		tgt.Header = internalHeader()
		if bodyFn != nil {
			tgt.Body = bodyFn()
		}
		return nil
	}
}

// newBearerTargeter creates a targeter authenticated with a run token or an API key.
func newBearerTargeter(method, path, token string, bodyFn func() []byte) vegeta.Targeter {
	return func(tgt *vegeta.Target) error {
		tgt.Method = method
		tgt.URL = baseURL + path
		tgt.Header = http.Header{
			"Authorization": []string{"Bearer " + token},
			"Content-Type":  []string{"application/json"},
		}
		if bodyFn != nil {
			tgt.Body = bodyFn()
		}
		return nil
	}
}

// updateTargets is how many resources an update test writes to in turn.
const updateTargets = 200

// baselineRequests is how many requests a baseline attack sends. A test whose
// request consumes its target, such as a delete, seeds this many.
func baselineRequests() int {
	return cfg.BaselineRate * int(cfg.BaselineDuration/time.Second)
}

// Data seeding (via HTTP to test server)

// seedJob creates a job and returns its ID.
func seedJob(t *testing.T, projectID string) string {
	t.Helper()
	slug := "load-" + newID()
	body := fmt.Sprintf(
		`{"project_id":%q,"name":"load-%s","slug":%q,"endpoint_url":"https://example.com/%s","max_attempts":3,"timeout_secs":60}`,
		projectID, slug, slug, slug,
	)
	resp := httpDo(t, "POST", "/v2/jobs/", body, nil)
	return resp["id"].(string)
}

// seedJobWithTags creates a job with tags and returns its ID.
func seedJobWithTags(t *testing.T, projectID string, tags map[string]string) string {
	t.Helper()
	slug := "load-" + newID()
	tagsJSON, _ := json.Marshal(tags)
	body := fmt.Sprintf(
		`{"project_id":%q,"name":"load-%s","slug":%q,"endpoint_url":"https://example.com/%s","max_attempts":3,"timeout_secs":60,"tags":%s}`,
		projectID, slug, slug, slug, tagsJSON,
	)
	resp := httpDo(t, "POST", "/v2/jobs/", body, nil)
	return resp["id"].(string)
}

// seedManyJobs creates n jobs and returns their IDs.
func seedManyJobs(t *testing.T, projectID string, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range n {
		ids[i] = seedJob(t, projectID)
		if i > 0 && i%100 == 0 {
			t.Logf("seeded %d/%d jobs", i, n)
		}
	}
	return ids
}

// seedRun triggers a job and returns the run ID.
func seedRun(t *testing.T, jobID string) string {
	t.Helper()
	body := `{"payload":{"load":"test"}}`
	resp := httpDo(t, "POST", "/v2/jobs/"+jobID+"/trigger", body, nil)
	runID, ok := resp["id"].(string)
	require.False(t, !ok ||
		runID ==
			"")

	return runID
}

// mintRunToken signs the token a dispatch would hand the current claim of a run.
func mintRunToken(t *testing.T, runID string) string {
	t.Helper()

	run, err := testStore.GetRunTokenState(context.Background(), runID)
	require.NoError(t, err)
	signed, err := crypto.SignRunToken(testJWTSigningKey, crypto.RunTokenClaims{
		Subject: runID,
		Attempt: run.Attempt,
		Claim:   run.ClaimGeneration,
	}, time.Now().Add(time.Hour))
	require.NoError(t, err)

	return signed
}

// seedManyRuns triggers a job n times and returns run IDs.
func seedManyRuns(t *testing.T, jobID string, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range n {
		ids[i] = seedRun(t, jobID)
		if i > 0 && i%100 == 0 {
			t.Logf("seeded %d/%d runs", i, n)
		}
	}
	return ids
}

// seedRunTerminal creates a run and transitions it to a terminal state.
func seedRunTerminal(t *testing.T, jobID string, status domain.RunStateName) string {
	t.Helper()
	id := seedRun(t, jobID)
	ctx := context.Background()

	err := testStore.UpdateRunStatus(ctx, id, domain.RunStateQueued, domain.RunStateRunning, map[string]any{
		"started_at": time.Now().UTC(),
	})
	require.NoError(t,

		err)

	switch status {
	case domain.RunStateCompleted:
		err = testStore.UpdateRunStatus(ctx, id, domain.RunStateRunning, domain.RunStateCompleted, map[string]any{
			"finished_at": time.Now().UTC(),
		})
	case domain.RunStateFailed:
		err = testStore.UpdateRunStatus(ctx, id, domain.RunStateRunning, domain.RunStateFailed, map[string]any{
			"failure_reason": domain.FailureReasonJobError,
			"finished_at":    time.Now().UTC(),
			"error":          "load test failure",
		})
	default:
		require.Failf(t, "test failure", "seedRunTerminal: unsupported terminal status %s", status)
	}
	require.NoError(t,

		err)

	return id
}

// seedPipeline creates a pipeline and returns its ID.
func seedPipeline(t *testing.T, projectID string) string {
	t.Helper()
	slug := "wf-load-" + newID()
	// A pipeline without a step cannot be triggered or dry run.
	body := fmt.Sprintf(
		`{"project_id":%q,"name":"load-%s","slug":%q,"enabled":true,"steps":[{"job_id":%q,"step_ref":"only"}]}`,
		projectID, slug, slug, seedJob(t, projectID),
	)
	resp := httpDo(t, "POST", "/v2/pipelines/", body, nil)
	return resp["id"].(string)
}

func seedSecret(t *testing.T, projectID string) string {
	t.Helper()
	secretKey := "secret-" + newID()
	body := fmt.Sprintf(
		`{"project_id":%q,"secret_key":%q,"value":"val-%s"}`,
		projectID, secretKey, newID(),
	)
	resp := httpDo(t, "POST", "/v2/secrets/", body, nil)
	secretID, ok := resp["id"].(string)
	require.False(t, !ok ||
		secretID ==
			"")

	return secretID
}

func seedPipelineRun(t *testing.T, projectID string) string {
	t.Helper()
	pipelineID := seedPipeline(t, projectID)
	resp := httpDo(t, "POST", fmt.Sprintf("/v2/pipelines/%s/trigger", pipelineID), `{"payload":{}}`, nil)
	wfRunID, ok := resp["id"].(string)
	if !ok || wfRunID == "" {
		wfRunID, _ = resp["pipeline_run_id"].(string)
	}
	require.NotEmpty(t,

		wfRunID,
	)

	return wfRunID
}

// seedRole creates a role and returns its ID.
func seedRole(t *testing.T) string {
	t.Helper()
	body := fmt.Sprintf(
		`{"name":"load-role-%s","description":"load test role","permissions":["jobs:read","runs:read","stats:read"]}`,
		newID(),
	)
	resp := httpDo(t, "POST", "/v2/roles", body, nil)
	return resp["id"].(string)
}

// seedAPIKey creates an API key and returns (keyID, rawKey).
func seedAPIKey(t *testing.T, projectID string, scopes []string) (keyID, rawKey string) {
	t.Helper()
	scopesJSON, _ := json.Marshal(scopes)
	body := fmt.Sprintf(
		`{"project_id":%q,"name":"load-key-%s","scopes":%s,"expires_in_days":30}`,
		projectID, newID(), scopesJSON,
	)
	resp := httpDo(t, "POST", "/v2/api-keys/", body, nil)
	return resp["id"].(string), resp["key"].(string)
}

// seedEnvironment creates an environment and returns its ID.
func seedEnvironment(t *testing.T, projectID string) string {
	t.Helper()
	slug := "env-" + newID()
	body := fmt.Sprintf(
		`{"project_id":%q,"name":"load-env-%s","slug":%q,"variables":{"KEY":"value","DB_HOST":"localhost"}}`,
		projectID, slug, slug,
	)
	resp := httpDo(t, "POST", "/v2/environments/", body, nil)
	return resp["id"].(string)
}

// seedJobGroup creates a job group and returns its ID.
func seedJobGroup(t *testing.T, projectID string) string {
	t.Helper()
	slug := "grp-" + newID()
	body := fmt.Sprintf(
		`{"project_id":%q,"name":"load-group-%s","slug":%q}`,
		projectID, slug, slug,
	)
	resp := httpDo(t, "POST", "/v2/job-groups/", body, nil)
	return resp["id"].(string)
}

// seedWebhookSubscription creates a webhook subscription and returns its ID. It is off, because a project
// may have only so many active ones.
func seedWebhookSubscription(t *testing.T, projectID string) string {
	t.Helper()
	body := fmt.Sprintf(
		`{"project_id":%q,"webhook_url":"https://example.com/webhook-%s","event_types":["run.completed","run.failed"],"enabled":false}`,
		projectID, newID(),
	)
	resp := httpDo(t, "POST", "/v2/webhook-subscriptions/", body, nil)
	return resp["id"].(string)
}

// seedEventTrigger creates an event trigger in the store directly.
func seedEventTrigger(t *testing.T, projectID string) (triggerID, eventKey string) {
	t.Helper()
	triggerID = testutil.ID("evt-" + newID())
	eventKey = "load:" + newID()
	trigger := &domain.EventTrigger{
		ID:          triggerID,
		EventKey:    eventKey,
		ProjectID:   projectID,
		SourceType:  domain.EventSourceJobRun,
		TriggerType: "event",
		Status:      domain.EventTriggerStatusWaiting,
		TimeoutSecs: 3600,
		RequestedAt: time.Now(),
		ExpiresAt:   time.Now().Add(time.Hour),
	}
	require.NoError(t,

		testStore.
			CreateEventTrigger(context.
				Background(),
				trigger,
			))

	return triggerID, eventKey
}

func testOrgID() string { return "org-" + testProject }

// seedOrgMember adds a user to the organization of the running test's project,
// which a user must belong to before taking a role in it.
func seedOrgMember(t *testing.T) string {
	t.Helper()
	org, err := store.NewOrgScope(testOrgID(), testProject)
	require.NoError(t, err)
	userID := "user-" + newID()
	require.NoError(t, testStore.AddOrgMember(context.Background(), org, userID, domain.OrgRoleMember, time.Now()))
	return userID
}

func seedOrgMembers(t *testing.T, n int) []string {
	t.Helper()
	userIDs := make([]string, n)
	for i := range userIDs {
		userIDs[i] = seedOrgMember(t)
	}
	return userIDs
}

// seedMember assigns a new member a new role, returning (roleID, userID).
func seedMember(t *testing.T) (roleID, userID string) {
	t.Helper()
	roleID = seedRole(t)
	return roleID, assignMember(t, roleID)
}

func assignMember(t *testing.T, roleID string) string {
	t.Helper()
	userID := seedOrgMember(t)
	body := fmt.Sprintf(`{"role_id":%q}`, roleID)
	httpDo(t, "PUT", "/v2/members/"+userID, body, nil)
	return userID
}

// HTTP helper

// httpDo performs an authenticated HTTP request and returns the decoded JSON body.
func httpDo(t *testing.T, method, path, body string, extraHeaders http.Header) map[string]any {
	t.Helper()
	status, respBody := send(t, method, path, body, extraHeaders)
	// Seeding is a client like any other: it waits when the server sheds it.
	for attempt := 1; status == http.StatusTooManyRequests && attempt < 10; attempt++ {
		time.Sleep(time.Second)
		status, respBody = send(t, method, path, body, extraHeaders)
	}
	require.Less(t, status, 400, "%s %s: %s", method, path, snippet(respBody, http.StatusText(status)))

	var result map[string]any
	if len(respBody) > 0 {
		if jsonErr := json.Unmarshal(respBody, &result); jsonErr != nil {
			return map[string]any{}
		}
	}
	return result
}

func send(t *testing.T, method, path, body string, extraHeaders http.Header) (status int, respBody []byte) {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, baseURL+path, r)
	require.NoError(t, err)
	req.Header = internalHeader()
	maps.Copy(req.Header, extraHeaders)

	resp, err := httpClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	respBody, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, respBody
}

// Utilities

func newID() string {
	return uuid.Must(uuid.NewV7()).String()
}

// mustClean truncates the tables under a stopped server and starts a new one, so
// no test sees the writes or the caches of the one before.
func mustClean(t *testing.T) {
	t.Helper()
	load.stop()
	require.NoError(t, testEnv.DB.CleanTables(context.Background()))
	require.NoError(t, load.start())
}

// newProject cleans the tables and creates the project the test works in.
func newProject(t *testing.T) string {
	t.Helper()
	mustClean(t)
	testProject = newID()
	require.NoError(t, testStore.CreateProject(context.Background(),
		&domain.Project{ID: testProject, OrgID: testOrgID(), Name: testProject}))
	return testProject
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		n, err := strconv.Atoi(v)
		if err == nil {
			return n
		}
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		d, err := time.ParseDuration(v)
		if err == nil {
			return d
		}
	}
	return fallback
}

func envFloat(key string, fallback float64) float64 {
	if v := os.Getenv(key); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err == nil {
			return f
		}
	}
	return fallback
}
