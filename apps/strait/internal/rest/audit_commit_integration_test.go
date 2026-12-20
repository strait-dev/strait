//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// heldAuditStore holds the first append, before it takes a connection, until
// released.
type heldAuditStore struct {
	*store.Queries

	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (h *heldAuditStore) AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error {
	h.once.Do(func() {
		close(h.started)
		<-h.release
	})
	return h.Queries.AppendAuditEvents(ctx, events...)
}

// The pool has one connection, and the request holds it. A second one taken for
// the audit entry would never come.
//
//nolint:paralleltest // shares the package's test database.
func TestDUR393_AuditBackpressureTakesNoSecondConnection(t *testing.T) {
	t.Run("DUR-393 a request waits for the audit writer without a second connection", testAuditOneConnection)
}

func testAuditOneConnection(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	cfg := db.Pool.Config()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	one, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(one.Close)
	pool := platformDefaultPool{store.NewScopedPool(one, one, false)}

	queries := store.NewWithContextRouting(pool)
	key, err := store.DeriveAuditSigningKey("audit-one-connection-secret")
	require.NoError(t, err)
	queries.SetAuditSigningKey(key)
	projectID := testutil.ID("audit-one-connection-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, queries.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-audit-one", Name: "one"}))

	held := &heldAuditStore{Queries: queries, started: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(held.release) })
	h := newBackpressureMetricsHarness(t)
	srv := NewServer(ServerDeps{
		Config:               &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:                held,
		TxPool:               pool,
		Metrics:              h.metrics,
		AuditAsyncBufferSize: minAuditAsyncBufferSize,
	})
	closeOnCleanup(t, srv)
	t.Cleanup(release)

	requestCtx := context.WithValue(ctx, ctxProjectIDKey, projectID)
	requestCtx = context.WithValue(requestCtx, ctxActorTypeKey, "api_key")
	requestCtx = context.WithValue(requestCtx, ctxActorIDKey, "apikey:audit-one")

	// One event in the committer's hands and a full queue. The emits that fill it
	// give up waiting at once; the request waits for as long as the test needs.
	orig := auditBackpressureWait
	t.Cleanup(func() { auditBackpressureWait = orig })
	auditBackpressureWait = time.Millisecond
	emitSubject(requestCtx, srv, "queued")
	<-held.started
	for range minAuditAsyncBufferSize {
		emitSubject(requestCtx, srv, "queued")
	}
	auditBackpressureWait = time.Minute
	waited := h.total(t, "strait_audit_events_backpressure_total")

	const subject = "job-under-backpressure"
	rec := httptest.NewRecorder()
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slug := "one-connection"
		testutil.MustCreateJob(t, r.Context(), queries, &testutil.JobOpts{ProjectID: &projectID, Slug: &slug})
		taken := one.Stat().AcquireCount()
		emitSubject(r.Context(), srv, subject)
		assert.Equal(t, taken, one.Stat().AcquireCount(), "the emit takes no connection")
		w.WriteHeader(http.StatusCreated)
	}))
	done := make(chan struct{})
	wg := tasks.New(t)
	wg.Go(func() {
		defer close(done)
		handler.ServeHTTP(rec, httptest.NewRequestWithContext(requestCtx, http.MethodPost, "/v2/jobs", nil))
	})

	require.Eventually(t, func() bool { return h.total(t, "strait_audit_events_backpressure_total") == waited+1 },
		10*time.Second, 5*time.Millisecond, "the request waits for room")
	assert.Zero(t, one.Stat().AcquiredConns(), "it waits holding no connection")
	select {
	case <-done:
		require.Fail(t, "the request answered before its event was handed over")
	default:
	}

	release()
	wg.Wait()
	require.Equal(t, http.StatusCreated, rec.Code)

	count := func(subjectID string) (n int) {
		require.NoError(t, db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM record_entries WHERE project_id = $1 AND subject_id = $2`, projectID, subjectID).Scan(&n))
		return n
	}
	assert.Equal(t, 1, count(subject), "the answer under backpressure has its entry stored")
	srv.Close()
	assert.Equal(t, 1+minAuditAsyncBufferSize, count("queued"))
	assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
}
