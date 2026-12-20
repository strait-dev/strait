//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// refusalHarness runs one write request at a time through the request
// transaction of rlsTxMiddleware, against a real database under the
// application role, so row level security applies as it does in production.
type refusalHarness struct {
	t         *testing.T
	db        *testutil.TestDB
	st        *store.Queries
	projectID string
}

func newRefusalHarness(t *testing.T) *refusalHarness {
	t.Helper()
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	key, err := store.DeriveAuditSigningKey("rls-tx-refusal-secret")
	require.NoError(t, err)
	st.SetAuditSigningKey(key)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-rls-tx-refusal", Name: "refusal project"}))
	return &refusalHarness{t: t, db: db, st: st, projectID: projectID}
}

func (h *refusalHarness) config() *config.Config {
	return &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey}
}

// server is the API server the router builds: its audit drainer runs.
func (h *refusalHarness) server() *Server {
	srv := NewServer(ServerDeps{Config: h.config(), Store: h.st, TxPool: appRoleScopedPool(h.t, h.db)})
	closeOnCleanup(h.t, srv)
	return srv
}

// serverWithoutDrainer is a server whose audit drainer never started, so an
// audit emit falls back to a write on the caller's goroutine.
func (h *refusalHarness) serverWithoutDrainer() *Server {
	return &Server{config: h.config(), store: h.st, txPool: appRoleScopedPool(h.t, h.db)}
}

// admissionAttempts bounds how often write sends a request again after the
// request transaction could not begin.
const admissionAttempts = 5

// write sends a POST through srv's request transaction to a handler that creates
// a job named slug, emits an audit entry about resource when resource is not
// empty, and answers status.
//
// The transaction must begin within databaseAdmissionOperationTimeout, a budget
// that a cold connection on a loaded database can exceed. The middleware then
// answers 429 without running the handler and stores nothing, which a client
// is told to retry. write retries only that case, recognised by the handler not
// having run, so a 429 that the handler itself answers is still asserted as is.
func (h *refusalHarness) write(srv *Server, status int, slug, resource string) {
	h.t.Helper()
	var rec *httptest.ResponseRecorder
	for attempt := 1; attempt <= admissionAttempts; attempt++ {
		ran := false
		handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ran = true
			testutil.MustCreateJob(h.t, r.Context(), h.st, &testutil.JobOpts{ProjectID: &h.projectID, Slug: &slug})
			if resource != "" {
				srv.emitAuditEventAsync(r.Context(), domain.AuditActionJobTriggered, "job", resource, map[string]any{"status": status})
			}
			w.WriteHeader(status)
		}))
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v2/jobs", nil)
		ctx := context.WithValue(req.Context(), ctxProjectIDKey, h.projectID)
		ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
		ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:rls-tx-refusal")
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req.WithContext(ctx))
		if ran || rec.Code != http.StatusTooManyRequests {
			break
		}
		time.Sleep(time.Duration(attempt) * 100 * time.Millisecond)
	}
	require.Equal(h.t, status, rec.Code)
}

func (h *refusalHarness) jobs(slug string) (n int) {
	h.t.Helper()
	require.NoError(h.t, h.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM jobs WHERE project_id = $1 AND slug = $2`, h.projectID, slug).Scan(&n))
	return n
}

func (h *refusalHarness) auditEntries(resource string) (n int) {
	h.t.Helper()
	require.NoError(h.t, h.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM record_entries WHERE project_id = $1 AND action = $2 AND subject_id = $3`,
		h.projectID, domain.AuditActionJobTriggered, resource).Scan(&n))
	return n
}

func TestRequestTxRollsBackRefusedWrites_REST214(t *testing.T) {
	h := newRefusalHarness(t)
	srv := h.server()

	t.Run("REST-214 a request that wrote and then answered 2xx keeps its row", func(t *testing.T) {
		h.write(srv, http.StatusCreated, "kept-by-201", "")
		assert.Equal(t, 1, h.jobs("kept-by-201"))
	})

	for _, status := range []int{
		http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound,
		http.StatusConflict, http.StatusUnprocessableEntity, http.StatusTooManyRequests,
	} {
		slug := "refused-by-" + strconv.Itoa(status)
		t.Run("REST-214 a request that wrote and then answered "+strconv.Itoa(status)+" leaves no row", func(t *testing.T) {
			h.write(srv, status, slug, "")
			assert.Zero(t, h.jobs(slug), "the write of a refused request is rolled back")
		})
	}

	t.Run("REST-214 a request that wrote and then answered 500 leaves no row", func(t *testing.T) {
		h.write(srv, http.StatusInternalServerError, "failed-by-500", "")
		assert.Zero(t, h.jobs("failed-by-500"))
	})
}

func TestRefusedRequestKeepsItsAuditEntry_REST215(t *testing.T) {
	t.Run("REST-215 the entry of a refused request survives while its write does not", func(t *testing.T) {
		h := newRefusalHarness(t)
		srv := h.server()

		resource := "job-refused-" + uuid.Must(uuid.NewV7()).String()
		h.write(srv, http.StatusForbidden, "refused-with-audit", resource)

		assert.Zero(t, h.jobs("refused-with-audit"), "the refused request's write is rolled back")
		require.Eventually(t, func() bool { return h.auditEntries(resource) == 1 }, 10*time.Second, 20*time.Millisecond,
			"the audit entry is written outside the rolled-back transaction")
	})

	t.Run("REST-215 the entry survives when the drainer is not running", func(t *testing.T) {
		h := newRefusalHarness(t)
		srv := h.serverWithoutDrainer()
		require.Nil(t, srv.auditAsyncCh)

		resource := "job-refused-" + uuid.Must(uuid.NewV7()).String()
		h.write(srv, http.StatusUnprocessableEntity, "refused-without-drainer", resource)

		assert.Zero(t, h.jobs("refused-without-drainer"))
		assert.Equal(t, 1, h.auditEntries(resource), "the write ran on a context without the request transaction")
	})

	t.Run("REST-215 the entry of a request that succeeded commits with its write", func(t *testing.T) {
		h := newRefusalHarness(t)
		srv := h.server()

		resource := "job-created-" + uuid.Must(uuid.NewV7()).String()
		h.write(srv, http.StatusCreated, "created-with-audit", resource)

		assert.Equal(t, 1, h.jobs("created-with-audit"))
		require.Eventually(t, func() bool { return h.auditEntries(resource) == 1 }, 10*time.Second, 20*time.Millisecond)
	})
}
