//go:build integration

package logdrain_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/logdrain"
	"strait/internal/projects"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/leakcheck"
	"strait/internal/testutil/tasks"
)

var testDB *testutil.TestDB

func TestMain(m *testing.M) {
	ctx := context.Background()

	var err error
	testDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "logdrain")
	if err != nil {
		log.Fatalf("setup test db: %v", err)
	}

	code := m.Run()
	testDB.Cleanup(ctx)
	os.Exit(leakcheck.Verify(code))
}

func newID() string {
	return uuid.Must(uuid.NewV7()).String()
}

func mustStore(t *testing.T) *store.Queries {
	t.Helper()
	require.False(t, testDB ==

		nil || testDB.
		Pool ==
		nil)

	return store.New(testDB.Pool)
}

func mustClean(t *testing.T, ctx context.Context) {
	t.Helper()
	require.NoError(t, testDB.
		CleanTables(ctx))
}

// seedProject creates a project in the DB for foreign key constraints.
func seedProject(t *testing.T, ctx context.Context, st *store.Queries, projectID string) {
	t.Helper()
	project := &domain.Project{
		ID:    projectID,
		OrgID: "org-" + projectID,
		Name:  "test-project-" + projectID,
	}
	require.NoError(t, st.CreateProject(
		ctx, project,
	))
}

// seedJob creates a job in the DB for foreign key constraints.
func seedJob(t *testing.T, ctx context.Context, st *store.Queries, projectID string) *domain.Job {
	t.Helper()
	job := &domain.Job{
		ID:          newID(),
		ProjectID:   projectID,
		Name:        "job-" + newID(),
		Slug:        "slug-" + newID(),
		EndpointURL: "https://example.com/webhook",
		MaxAttempts: 3,
		TimeoutSecs: 120,
		Enabled:     true,
	}
	require.NoError(t, st.CreateJob(ctx,
		job))

	return job
}

// seedFedRun creates a completed run with the given number of events and feeds
// it to the project's drains, as the event relay does.
func seedFedRun(t *testing.T, ctx context.Context, st *store.Queries, job *domain.Job, events int) (*domain.JobRun, []string) {
	t.Helper()
	run := testutil.MustCreateRun(t, ctx, st, job, nil)
	require.NoError(t, st.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
	require.NoError(t, st.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
		map[string]any{"finished_at": time.Now()}))
	ids := make([]string, 0, events)
	for i := range events {
		ids = append(ids, seedEvent(t, ctx, st, run.ID, fmt.Sprintf("line %d", i)).ID)
	}
	require.NoError(t, st.CreateOutboxLogDrainRuns(ctx, store.NewSystemScope("log-drain-test"),
		[]store.OutboxLogDrainRun{{ProjectID: job.ProjectID, RunID: run.ID}}))
	return run, ids
}

// seedLine adds a log line of the given level to a run.
func seedLine(t *testing.T, ctx context.Context, st *store.Queries, runID, level string) string {
	t.Helper()
	event := &domain.RunEvent{
		ID: newID(), RunID: runID, Type: domain.EventLog, Level: level, Message: "a " + level + " line",
		Data: json.RawMessage(`{}`),
	}
	require.NoError(t, st.InsertEvent(ctx, event))
	return event.ID
}

// seedEvent creates a run event in the DB.
func seedEvent(t *testing.T, ctx context.Context, st *store.Queries, runID, message string) *domain.RunEvent {
	t.Helper()
	event := &domain.RunEvent{
		ID:      newID(),
		RunID:   runID,
		Type:    domain.EventLog,
		Level:   "info",
		Message: message,
		Data:    json.RawMessage(`{}`),
	}
	require.NoError(t, st.InsertEvent(ctx,
		event))

	return event
}

// seedLogDrain creates an enabled log drain in the DB.
func seedLogDrain(t *testing.T, ctx context.Context, st *store.Queries, projectID, endpointURL string, levels ...string) *domain.LogDrain {
	t.Helper()
	drain := &domain.LogDrain{
		ID:          newID(),
		ProjectID:   projectID,
		Name:        "drain-" + newID(),
		DrainType:   "http",
		EndpointURL: endpointURL,
		AuthType:    "bearer",
		AuthConfig:  map[string]string{"token": "test-token"},
		LevelFilter: levels,
		Enabled:     true,
	}
	require.NoError(t, st.CreateLogDrain(ctx, drain))

	return drain
}

// endpoint records what a drain receives and answers with status.
type endpoint struct {
	*httptest.Server

	mu       sync.Mutex
	requests []received
	status   func(call int) int
}

type received struct {
	path, token, authorization string
	eventIDs                   []string
	// total counts every event of the request, state changes included.
	total int
}

func newEndpoint(t *testing.T, status func(call int) int) *endpoint {
	t.Helper()
	e := &endpoint{status: status}
	e.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []domain.RunEvent
		if err := json.NewDecoder(r.Body).Decode(&events); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		got := received{
			path:          r.URL.Path,
			token:         r.Header.Get("Idempotency-Key"),
			authorization: r.Header.Get("Authorization"),
			total:         len(events),
		}
		// A run's timeline also holds its state changes; the tests follow the
		// lines they wrote.
		for _, event := range events {
			if event.Type == domain.EventLog {
				got.eventIDs = append(got.eventIDs, publicid.UUID(event.ID))
			}
		}
		e.mu.Lock()
		e.requests = append(e.requests, got)
		call := len(e.requests)
		e.mu.Unlock()
		if e.status != nil {
			w.WriteHeader(e.status(call))
		}
	}))
	t.Cleanup(e.Close)
	return e
}

func (e *endpoint) snapshot() []received {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]received(nil), e.requests...)
}

// eventsAt returns the event IDs received on a path, with repeats.
func (e *endpoint) eventsAt(path string) []string {
	var ids []string
	for _, r := range e.snapshot() {
		if r.path == path {
			ids = append(ids, r.eventIDs...)
		}
	}
	return ids
}

// startNode runs a worker until the returned stop is called or the test ends.
func startNode(t *testing.T) (stop func()) {
	t.Helper()
	return startNodeOn(t, mustStore(t))
}

func startNodeOn(t *testing.T, st *store.Queries) (stop func()) {
	t.Helper()
	w := logdrain.NewWorker(st, logdrain.NewTestService(), 20*time.Millisecond)
	running := tasks.New(t)
	running.Go(func() { w.Run(context.Background()) })
	stop = sync.OnceFunc(func() {
		w.Stop()
		running.Wait()
	})
	t.Cleanup(stop)
	return stop
}

func newDrainProject(t *testing.T, ctx context.Context, st *store.Queries) *domain.Job {
	t.Helper()
	projectID := testutil.ID("proj-" + newID())
	seedProject(t, ctx, st, projectID)
	return seedJob(t, ctx, st, projectID)
}

// cursorsAt reports whether every drain's cursor has passed its project's feed.
func cursorsAt(t *testing.T, ctx context.Context) bool {
	t.Helper()
	var behind int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT count(*) FROM log_drains d
		JOIN log_drain_feed f ON f.project_id = d.project_id AND f.created_at >= d.created_at
		LEFT JOIN log_drain_cursors c ON c.project_id = d.project_id AND c.drain_id = d.id
		WHERE d.enabled AND f.seq > COALESCE(c.last_seq, 0)`).Scan(&behind))
	return behind == 0
}

func waitDelivered(t *testing.T, ctx context.Context) {
	t.Helper()
	require.Eventually(t, func() bool { return cursorsAt(t, ctx) }, 15*time.Second, 10*time.Millisecond)
}

func TestWorkerOnPostgres(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-190 EVT-195 the events of several runs arrive in one authorized request", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		job := newDrainProject(t, ctx, st)
		sink := newEndpoint(t, nil)
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/a")
		var want []string
		for i := range 3 {
			_, ids := seedFedRun(t, ctx, st, job, i+1)
			want = append(want, ids...)
		}

		startNode(t)
		waitDelivered(t, ctx)

		requests := sink.snapshot()
		require.Len(t, requests, 1)
		assert.Equal(t, want, requests[0].eventIDs)
		assert.Equal(t, "Bearer test-token", requests[0].authorization)
		assert.NotEmpty(t, requests[0].token)
	})

	t.Run("EVT-190 EVT-201 a drain receives only the levels its filter names", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		job := newDrainProject(t, ctx, st)
		sink := newEndpoint(t, nil)
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/all")
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/alerts", "error", "Warn")
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/info", "info")

		run, _ := seedFedRun(t, ctx, st, job, 0)
		debug := seedLine(t, ctx, st, run.ID, "debug")
		info := seedLine(t, ctx, st, run.ID, "info")
		warn := seedLine(t, ctx, st, run.ID, "warn")
		failure := seedLine(t, ctx, st, run.ID, "ERROR")
		spelled := seedLine(t, ctx, st, run.ID, "Warning")
		unset := seedLine(t, ctx, st, run.ID, "")

		startNode(t)
		waitDelivered(t, ctx)

		assert.ElementsMatch(t, []string{debug, info, warn, failure, spelled, unset}, sink.eventsAt("/all"))
		assert.ElementsMatch(t, []string{warn, failure, spelled}, sink.eventsAt("/alerts"),
			"levels match in any case, and warning is a spelling of warn")
		assert.ElementsMatch(t, []string{info, unset}, sink.eventsAt("/info"), "a line with no level is info")
		for _, request := range sink.snapshot() {
			switch request.path {
			case "/alerts":
				assert.Equal(t, 3, request.total, "state changes are info, so they are left out")
			case "/info":
				assert.Equal(t, 4, request.total, "two lines and the run's two state changes")
			}
		}
	})

	t.Run("EVT-190 a filter without info still receives how a failed run ended", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		job := newDrainProject(t, ctx, st)
		sink := newEndpoint(t, nil)
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/alerts", "error")
		run := testutil.MustCreateRun(t, ctx, st, job, nil)
		require.NoError(t, st.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		require.NoError(t, st.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateFailed,
			map[string]any{"finished_at": time.Now(), "failure_reason": domain.FailureReasonJobError}))
		require.NoError(t, st.CreateOutboxLogDrainRuns(ctx, store.NewSystemScope("log-drain-test"),
			[]store.OutboxLogDrainRun{{ProjectID: job.ProjectID, RunID: run.ID}}))

		startNode(t)
		waitDelivered(t, ctx)

		requests := sink.snapshot()
		require.Len(t, requests, 1)
		assert.Equal(t, 1, requests[0].total, "the move to failed, and not the move to running")
	})

	t.Run("EVT-195 runs with nothing a filter names are passed without a request", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		job := newDrainProject(t, ctx, st)
		sink := newEndpoint(t, nil)
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/alerts", "error")
		for range 3 {
			seedFedRun(t, ctx, st, job, 2)
		}

		stop := startNode(t)
		waitDelivered(t, ctx)
		assert.Empty(t, sink.snapshot())

		stop()

		run, _ := seedFedRun(t, ctx, st, job, 1)
		failure := seedLine(t, ctx, st, run.ID, "error")
		startNode(t)
		waitDelivered(t, ctx)
		require.Len(t, sink.snapshot(), 1)
		assert.Equal(t, []string{failure}, sink.eventsAt("/alerts"))
	})

	t.Run("EVT-195 a run larger than a batch is read and sent whole", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		job := newDrainProject(t, ctx, st)
		sink := newEndpoint(t, nil)
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/a")
		_, first := seedFedRun(t, ctx, st, job, 600)
		_, second := seedFedRun(t, ctx, st, job, 1100)

		startNode(t)
		waitDelivered(t, ctx)

		requests := sink.snapshot()
		require.Len(t, requests, 2)
		assert.Equal(t, first, requests[0].eventIDs)
		assert.Equal(t, second, requests[1].eventIDs)
	})

	t.Run("EVT-199 a restart delivers no run twice", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		job := newDrainProject(t, ctx, st)
		sink := newEndpoint(t, nil)
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/a")
		_, before := seedFedRun(t, ctx, st, job, 2)

		stop := startNode(t)
		waitDelivered(t, ctx)
		stop()
		startNode(t)
		_, after := seedFedRun(t, ctx, st, job, 1)
		waitDelivered(t, ctx)

		assert.Equal(t, append(before, after...), sink.eventsAt("/a"))
	})

	t.Run("EVT-199 two nodes send each event to each drain once", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		sink := newEndpoint(t, nil)
		want := map[string][]string{}
		jobs := make([]*domain.Job, 0, 6)
		for i := range 6 {
			job := newDrainProject(t, ctx, st)
			jobs = append(jobs, job)
			seedLogDrain(t, ctx, st, job.ProjectID, fmt.Sprintf("%s/%d", sink.URL, i))
		}

		startNode(t)
		startNode(t)
		for range 5 {
			for i, job := range jobs {
				_, ids := seedFedRun(t, ctx, st, job, 2)
				path := fmt.Sprintf("/%d", i)
				want[path] = append(want[path], ids...)
			}
		}
		waitDelivered(t, ctx)

		for path, ids := range want {
			assert.Equal(t, ids, sink.eventsAt(path), "drain %s", path)
		}
	})

	t.Run("EVT-196 a 5xx then a 200 delivers the same batch", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		job := newDrainProject(t, ctx, st)
		sink := newEndpoint(t, func(call int) int {
			if call == 1 {
				return http.StatusServiceUnavailable
			}
			return http.StatusOK
		})
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/a")
		seedFedRun(t, ctx, st, job, 2)

		startNode(t)
		waitDelivered(t, ctx)

		requests := sink.snapshot()
		require.Len(t, requests, 2)
		assert.Equal(t, requests[0].token, requests[1].token)
		assert.Equal(t, requests[0].eventIDs, requests[1].eventIDs)
	})

	t.Run("EVT-197 a 401 is given up on at once and the drain moves on", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		job := newDrainProject(t, ctx, st)
		sink := newEndpoint(t, func(call int) int {
			if call == 1 {
				return http.StatusUnauthorized
			}
			return http.StatusOK
		})
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/a")
		_, refused := seedFedRun(t, ctx, st, job, 1)

		startNode(t)
		waitDelivered(t, ctx)
		_, next := seedFedRun(t, ctx, st, job, 1)
		waitDelivered(t, ctx)

		assert.Equal(t, append(refused, next...), sink.eventsAt("/a"))
	})

	t.Run("EVT-198 a hanging endpoint delays no other drain", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		release := make(chan struct{})
		hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(hung.Close)
		slow := newDrainProject(t, ctx, st)
		seedLogDrain(t, ctx, st, slow.ProjectID, hung.URL)
		seedFedRun(t, ctx, st, slow, 1)
		job := newDrainProject(t, ctx, st)
		sink := newEndpoint(t, nil)
		seedLogDrain(t, ctx, st, job.ProjectID, sink.URL+"/a")

		startNode(t)
		// Registered after the node, so the request ends before the node stops.
		t.Cleanup(func() { close(release) })
		for range 3 {
			_, ids := seedFedRun(t, ctx, st, job, 1)
			require.Eventually(t, func() bool {
				return slices.Contains(sink.eventsAt("/a"), ids[0])
			}, 2*time.Second, 10*time.Millisecond)
		}
	})

	t.Run("EVT-194 a disabled drain receives nothing", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		job := newDrainProject(t, ctx, st)
		off := newEndpoint(t, nil)
		on := newEndpoint(t, nil)
		disabled := seedLogDrain(t, ctx, st, job.ProjectID, off.URL+"/off")
		require.NoError(t, st.UpdateLogDrain(ctx, disabled.ID, job.ProjectID, map[string]any{"enabled": false}))
		seedLogDrain(t, ctx, st, job.ProjectID, on.URL+"/on")
		seedFedRun(t, ctx, st, job, 1)

		startNode(t)
		waitDelivered(t, ctx)

		assert.Len(t, on.snapshot(), 1)
		assert.Empty(t, off.snapshot())
	})
}

// TestService_DrainRunEvents_HTTPEndpoint verifies the Service sends events
// to a real HTTP endpoint with correct payload format.
func TestService_DrainRunEvents_HTTPEndpoint(t *testing.T) {
	var capturedBody []byte
	var capturedContentType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedContentType = r.Header.Get("Content-Type")
		var err error
		capturedBody, err = json.Marshal(nil) // reset
		_ = err
		buf := make([]byte, r.ContentLength)
		n, _ := r.Body.Read(buf)
		capturedBody = buf[:n]
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	drain := &domain.LogDrain{
		ID:          testutil.ID("drain-test"),
		ProjectID:   testutil.ID("proj-test"),
		EndpointURL: srv.URL,
		AuthType:    "bearer",
		AuthConfig:  map[string]string{"token": "my-secret"},
	}

	events := []domain.RunEvent{
		{ID: testutil.ID("evt-1"), RunID: testutil.ID("run-1"), Type: domain.EventLog, Message: "hello"},
		{ID: testutil.ID("evt-2"), RunID: testutil.ID("run-1"), Type: domain.EventLog, Message: "world"},
	}

	svc := logdrain.NewTestService()
	require.NoError(t, svc.DrainRunEvents(context.Background(), drain,
		events,
	))
	assert.Equal(t, "application/json",

		capturedContentType,
	)

	var decoded []domain.RunEvent
	require.NoError(t, json.Unmarshal(capturedBody,

		&decoded))
	require.Len(t, decoded, 2)
}

// TestService_DrainRunEvents_BasicAuth_EVT191 verifies basic auth credentials are
// sent correctly to the HTTP endpoint.
func TestService_DrainRunEvents_BasicAuth_EVT191(t *testing.T) {
	var capturedUser, capturedPass string
	var basicOK bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedUser, capturedPass, basicOK = r.BasicAuth()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	drain := &domain.LogDrain{
		EndpointURL: srv.URL,
		AuthType:    "basic",
		AuthConfig:  map[string]string{"username": "admin", "password": "secret123"},
	}

	events := []domain.RunEvent{{ID: testutil.ID("evt-1"), RunID: testutil.ID("run-1"), Message: "test"}}

	svc := logdrain.NewTestService()
	require.NoError(t, svc.DrainRunEvents(context.Background(), drain,
		events,
	))
	require.True(t, basicOK)
	assert.Equal(t, "admin", capturedUser)
	assert.Equal(t, "secret123",

		capturedPass,
	)
}

// TestService_DrainRunEvents_EndpointError verifies that a server error
// from the drain endpoint is propagated as an error.
func TestService_DrainRunEvents_EndpointError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	drain := &domain.LogDrain{
		EndpointURL: srv.URL,
		AuthType:    "",
	}

	events := []domain.RunEvent{{ID: testutil.ID("evt-1"), RunID: testutil.ID("run-1"), Message: "test"}}

	svc := logdrain.NewTestService()
	err := svc.DrainRunEvents(context.Background(), drain, events)
	require.Error(t, err)
}

// TestDrainCarriesNoSecret_E2E037 runs every shape against a sink and looks for the secrets of the project in what
// the sink got.
func TestDrainCarriesNoSecret_E2E037(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)
	const key = "0123456789abcdef0123456789abcdef"
	provider, err := crypto.NewLocalKeyProvider(crypto.NewSecretString(key))
	require.NoError(t, err)
	st.SetSealer(projects.NewStoreSealer(projects.NewSealer(provider)))
	st.SetSecretEncryptionKey(key)
	job := newDrainProject(t, ctx, st)
	scope, err := store.NewProjectScope(job.ProjectID)
	require.NoError(t, err)

	const sealed, apiKey = "sealed-value-of-a-job", "strait_e2e037_api_key_in_the_clear"
	env := &domain.Environment{ProjectID: job.ProjectID, Name: "prod", Slug: "prod"}
	require.NoError(t, st.CreateEnvironment(ctx, scope, env))
	require.NoError(t, st.CreateJobSecret(ctx, scope, &domain.JobSecret{
		ProjectID: job.ProjectID, JobID: job.ID, Environment: env.ID, SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte(sealed)),
	}))
	require.NoError(t, st.CreateAPIKey(ctx, &domain.APIKey{
		ID: newID(), ProjectID: job.ProjectID, Name: "key", KeyHash: crypto.HashAPIKey(apiKey), KeyPrefix: apiKey[:10], Scopes: []string{"*"},
	}))

	type request struct{ body, authorization, datadogKey string }
	var (
		mu  sync.Mutex
		got = map[string][]request{}
	)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		got[r.URL.Path] = append(got[r.URL.Path], request{string(body), r.Header.Get("Authorization"), r.Header.Get("Dd-Api-Key")})
	}))
	t.Cleanup(sink.Close)
	for _, kind := range domain.LogDrainTypes() {
		auth := domain.LogDrainAuthToken
		if kind == domain.LogDrainTypeHTTP {
			auth = "bearer"
		}
		require.NoError(t, st.CreateLogDrain(ctx, &domain.LogDrain{
			ID: newID(), ProjectID: job.ProjectID, Name: kind, DrainType: kind, EndpointURL: sink.URL + "/" + kind, AuthType: auth,
			AuthConfig: map[string]string{"token": "credential-of-" + kind}, Enabled: true,
		}))
	}

	run, lines := seedFedRun(t, ctx, st, job, 3)
	runToken, err := crypto.SignRunToken(key, crypto.RunTokenClaims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: run.ID}, Attempt: 1, Claim: 1,
	}, time.Now().Add(time.Hour))
	require.NoError(t, err)
	var apiKeyHash, storedSecret string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT key_hash FROM api_keys WHERE project_id = $1`, job.ProjectID).Scan(&apiKeyHash))
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT row_to_json(s)::text FROM secrets s WHERE project_id = $1`, job.ProjectID).Scan(&storedSecret))
	require.NotContains(t, storedSecret, sealed, "the job's value is stored in the clear")

	startNodeOn(t, st)
	waitDelivered(t, ctx)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, "Bearer credential-of-http", got["/http"][0].authorization)
	assert.Equal(t, "credential-of-datadog", got["/datadog"][0].datadogKey)
	assert.Equal(t, "Splunk credential-of-splunk", got["/splunk"][0].authorization)
	for _, kind := range domain.LogDrainTypes() {
		requests := got["/"+kind]
		require.Len(t, requests, 1, kind)
		for _, id := range lines {
			assert.Contains(t, requests[0].body, publicid.Encode(domain.IDPrefixRunEvent, id), "%s missed a line", kind)
		}
		assert.Contains(t, requests[0].body, publicid.Encode(domain.IDPrefixRun, run.ID))
		for name, secret := range map[string]string{
			"sealed value": sealed, "API key": apiKey, "API key hash": apiKeyHash, "run token": runToken,
			"credential": "credential-of-", "encryption key": key,
		} {
			assert.NotContains(t, requests[0].body, secret, "%s carries the %s", kind, name)
		}
	}
}
