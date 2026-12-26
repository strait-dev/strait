//go:build integration

package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/store"
	"strait/internal/testutil"
)

// idemTxCommitProbe wraps the request transaction so a test can look at the
// database in the window after the transaction commits and before the
// middleware's after-commit hooks run. A process killed in that window leaves
// exactly the state the probe reads.
type idemTxCommitProbe struct {
	pgx.Tx
	afterCommit func()
}

func (p idemTxCommitProbe) Commit(ctx context.Context) error {
	if err := p.Tx.Commit(ctx); err != nil {
		return err
	}
	if p.afterCommit != nil {
		p.afterCommit()
	}
	return nil
}

type idemTxPool struct {
	store.TxBeginner
	afterCommit func()
	failCommit  bool
}

func (p idemTxPool) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := p.TxBeginner.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if p.failCommit {
		return idemTxFailingCommit{Tx: tx}, nil
	}
	return idemTxCommitProbe{Tx: tx, afterCommit: p.afterCommit}, nil
}

// idemTxFailingCommit rolls the transaction back and reports a failed commit.
type idemTxFailingCommit struct{ pgx.Tx }

func (f idemTxFailingCommit) Commit(ctx context.Context) error {
	_ = f.Tx.Rollback(ctx)
	return errors.New("commit failed")
}

type idemTxHarness struct {
	db        *testutil.TestDB
	srv       *Server
	projectID string
	handler   http.Handler
	status    atomic.Int32
	calls     atomic.Int32
}

func newIdemTxHarness(t *testing.T, afterCommit func(h *idemTxHarness)) *idemTxHarness {
	t.Helper()
	ctx := context.Background()
	db, err := testutil.SetupTestDB(ctx, "../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(ctx) })

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	st.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	h := &idemTxHarness{db: db, projectID: testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())}
	h.srv = NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  &mockQueue{},
	})
	t.Cleanup(h.srv.Close)
	h.srv.txPool = idemTxPool{TxBeginner: db.Pool, afterCommit: func() {
		if afterCommit != nil {
			afterCommit(h)
		}
	}}

	h.handler = h.srv.rlsTxMiddleware(h.srv.idempotencyMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		h.calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(int(h.status.Load()))
		_, _ = w.Write([]byte(`{"id":"run-1"}`))
	})))
	return h
}

func (h *idemTxHarness) do(key string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v2/jobs/job-1/trigger", strings.NewReader(`{}`))
	req.Header.Set("Idempotency-Key", key)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, h.projectID)
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:test-actor")
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req.WithContext(ctx))
	return rec
}

func (h *idemTxHarness) keyStatus(t *testing.T) (string, bool) {
	t.Helper()
	var status string
	err := h.db.Pool.QueryRow(context.Background(),
		`SELECT status FROM idempotency_keys WHERE project_id = $1`, h.projectID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false
	}
	require.NoError(t, err)
	return status, true
}

func TestIdempotencyTx_KeyResultIsCommittedWithTheRequest(t *testing.T) {
	t.Run("DUR-079 the key result is saved in the transaction that commits the run", func(t *testing.T) {
		var statusAtCommit string
		var probed bool
		h := newIdemTxHarness(t, func(h *idemTxHarness) {
			if probed {
				return
			}
			probed = true
			// The window a kill leaves open: committed, hooks not yet run.
			require.NoError(t, h.db.Pool.QueryRow(context.Background(),
				`SELECT status FROM idempotency_keys WHERE project_id = $1`, h.projectID).Scan(&statusAtCommit))
		})
		h.status.Store(http.StatusCreated)

		first := h.do("trigger-key-1")
		require.Equal(t, http.StatusCreated, first.Code)
		require.True(t, probed, "the commit probe never ran")
		assert.Equal(t, "completed", statusAtCommit,
			"a process killed after the commit would leave this key status and block every retry")

		retry := h.do("trigger-key-1")
		assert.Equal(t, http.StatusCreated, retry.Code, "a retry after the commit must replay the result, not get 409")
		assert.Equal(t, "true", retry.Header().Get("Idempotency-Replayed"))
		assert.JSONEq(t, `{"id":"run-1"}`, retry.Body.String())
		assert.EqualValues(t, 1, h.calls.Load(), "the retry must not run the handler again")
	})
}

func TestIdempotencyTx_RejectedRequestReleasesItsKey(t *testing.T) {
	for _, tc := range []struct {
		id     string
		status int
	}{
		{"RUNS-289 a rate limited request (429)", http.StatusTooManyRequests},
		{"RUNS-289 a bad request (400)", http.StatusBadRequest},
		{"RUNS-289 a missing resource (404)", http.StatusNotFound},
		{"RUNS-289 a server error (500)", http.StatusInternalServerError},
	} {
		t.Run(tc.id+" leaves no pending key", func(t *testing.T) {
			h := newIdemTxHarness(t, nil)
			h.status.Store(int32(tc.status))

			rejected := h.do("rejected-key")
			require.Equal(t, tc.status, rejected.Code)
			_, held := h.keyStatus(t)
			assert.False(t, held, "the rejected request left its key row behind")

			h.status.Store(http.StatusCreated)
			retry := h.do("rejected-key")
			assert.Equal(t, http.StatusCreated, retry.Code, "a retry with the same key after the rejection must run, not get 409")
			assert.EqualValues(t, 2, h.calls.Load())
		})
	}
}

func TestIdempotencyTx_FailedCommitLeavesNoKey(t *testing.T) {
	t.Run("DUR-079 a failed commit leaves no key for the retry to trip on", func(t *testing.T) {
		h := newIdemTxHarness(t, nil)
		h.srv.txPool = idemTxPool{TxBeginner: h.db.Pool, failCommit: true}
		h.status.Store(http.StatusCreated)

		failed := h.do("commit-fails")
		require.Equal(t, http.StatusInternalServerError, failed.Code)
		_, held := h.keyStatus(t)
		assert.False(t, held, "the key row outlived the transaction that failed to commit")

		h.srv.txPool = idemTxPool{TxBeginner: h.db.Pool}
		retry := h.do("commit-fails")
		assert.Equal(t, http.StatusCreated, retry.Code)
	})
}

// A key answers for a day. After it, the same key is a new request, whether or not the sweep has removed the row.
func TestREST063_AKeyExpiresAfterADay(t *testing.T) {
	ctx := context.Background()
	for _, swept := range []bool{true, false} {
		h := newIdemTxHarness(t, nil)
		h.status.Store(http.StatusCreated)
		age := func(hours int) {
			_, err := h.db.Pool.Exec(ctx, `UPDATE idempotency_keys SET expires_at = expires_at - make_interval(hours => $2) WHERE project_id = $1`, h.projectID, hours)
			require.NoError(t, err)
			if swept {
				_, err = store.New(h.db.Pool).CleanExpiredIdempotencyKeys(ctx, store.NewSystemScope("sweep the idempotency keys of a test"))
				require.NoError(t, err)
			}
		}
		require.Equal(t, http.StatusCreated, h.do("daily").Code)

		age(23)
		assert.Equal(t, "true", h.do("daily").Header().Get("Idempotency-Replayed"))
		require.EqualValues(t, 1, h.calls.Load())

		age(2)
		_, held := h.keyStatus(t)
		assert.Equal(t, !swept, held)
		again := h.do("daily")
		assert.Equal(t, http.StatusCreated, again.Code)
		assert.Empty(t, again.Header().Get("Idempotency-Replayed"))
		assert.EqualValues(t, 2, h.calls.Load(), "swept: %v", swept)
	}
}
