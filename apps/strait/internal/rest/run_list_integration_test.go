//go:build integration

package rest

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

type runListFixture struct {
	srv       *Server
	projectID string
	parent    *domain.JobRun
	child     *domain.JobRun
	dead      *domain.JobRun
}

func newRunListFixture(tb testing.TB, db *testutil.TestDB, payload []byte) runListFixture {
	tb.Helper()
	ctx := context.Background()
	require.NoError(tb, db.CleanTables(ctx))

	q := store.NewWithContextRouting(appRoleScopedPool(tb, db))
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  q,
		Queue:  &mockQueue{},
	})
	closeOnCleanup(tb, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "run list project")
	require.NoError(tb, err)
	job := testutil.MustCreateJob(tb, ctx, q, &testutil.JobOpts{ProjectID: &projectID})

	completed, deadLetter := domain.RunStateCompleted, domain.RunStateDeadLetter
	parent := testutil.MustCreateRun(tb, ctx, q, job, &testutil.RunOpts{Status: &completed, Payload: payload})
	child := testutil.MustCreateRun(tb, ctx, q, job, &testutil.RunOpts{Status: &completed, Payload: payload, ParentRunID: &parent.ID})
	dead := testutil.MustCreateRun(tb, ctx, q, job, &testutil.RunOpts{Status: &deadLetter, Payload: payload})

	_, err = db.Pool.Exec(ctx, `UPDATE runs SET result = '{"ok":true}', dispatch_trace = '{"total_ms":5}',
		metadata = '{"team":"infra"}' WHERE project_id = $1`, projectID)
	require.NoError(tb, err)

	return runListFixture{srv: srv, projectID: projectID, parent: parent, child: child, dead: dead}
}

func (f runListFixture) get(tb testing.TB, path string) *httptest.ResponseRecorder {
	tb.Helper()
	rec := httptest.NewRecorder()
	publicidtest.Customer(f.srv).ServeHTTP(rec, authedProjectRequest(http.MethodGet, path, "", f.projectID))
	require.Equal(tb, http.StatusOK, rec.Code, rec.Body.String())
	return rec
}

// REST-189: no list of runs carries a payload, result or dispatch trace; the run detail does.
func TestIntegration_RunListsReturnSummaries_REST189(t *testing.T) {
	f := newRunListFixture(t, getTriggerLimitTestDB(t), []byte(`{"order":"A-1"}`))

	lists := map[string]string{
		"/v2/runs": f.parent.ID,
		`/v2/runs?payload_contains={"order":"A-1"}`: f.parent.ID,
		"/v2/runs?parent_run_id=" + f.parent.ID:     f.child.ID,
		"/v2/runs/" + f.child.ID + "/lineage":       f.child.ID,
		"/v2/dead-letters":                          f.dead.ID,
	}
	for path, want := range lists {
		t.Run(path, func(t *testing.T) {
			var page struct {
				Data []map[string]any `json:"data"`
			}
			require.NoError(t, json.Unmarshal(f.get(t, path).Body.Bytes(), &page))

			ids := make([]any, 0, len(page.Data))
			for _, run := range page.Data {
				ids = append(ids, run["id"])
				assert.NotContains(t, run, "payload")
				assert.NotContains(t, run, "result")
				assert.NotContains(t, run, "dispatch_trace")
				assert.Equal(t, map[string]any{"team": "infra"}, run["metadata"])
				assert.NotEmpty(t, run["status"])
			}
			assert.Contains(t, ids, want)
		})
	}

	var run Run
	require.NoError(t, json.Unmarshal(f.get(t, "/v2/runs/"+f.parent.ID).Body.Bytes(), &run))
	assert.JSONEq(t, `{"order":"A-1"}`, string(run.Payload))
	assert.JSONEq(t, `{"ok":true}`, string(run.Result))
	require.NotNil(t, run.DispatchTrace)
	assert.EqualValues(t, 5, run.DispatchTrace.TotalMs)
}

// The database outlives one benchmark invocation, which -count repeats.
var runListBenchDB = sync.OnceValues(func() (*testutil.TestDB, error) {
	return testutil.SetupSharedTestDB(context.Background(), "../../migrations", "api-run-list-bench")
})

// BenchmarkRunList reads a page of 50 runs that each carry a 256KB payload.
func BenchmarkRunList(b *testing.B) {
	ctx := context.Background()
	db, err := runListBenchDB()
	require.NoError(b, err)

	random := make([]byte, 192<<10)
	_, err = rand.Read(random)
	require.NoError(b, err)
	payload, err := json.Marshal(map[string]string{"blob": base64.StdEncoding.EncodeToString(random)})
	require.NoError(b, err)

	f := newRunListFixture(b, db, payload)
	q := store.NewWithContextRouting(appRoleScopedPool(b, db))
	job := testutil.MustCreateJob(b, ctx, q, &testutil.JobOpts{ProjectID: &f.projectID})
	completed := domain.RunStateCompleted
	for range 47 {
		testutil.MustCreateRun(b, ctx, q, job, &testutil.RunOpts{Status: &completed, Payload: payload})
	}

	var bytes int
	b.ReportAllocs()
	for b.Loop() {
		bytes = f.get(b, "/v2/runs?limit=50").Body.Len()
	}
	b.ReportMetric(float64(bytes), "resp-bytes/op")
}
