package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/store"
)

func TestRLSTxMiddleware_CommitFailureDoesNotLeakSuccessResponse_REST100(t *testing.T) {
	t.Parallel()

	commitErr := errors.New("commit failed")
	tx := &fakeRLSTx{commitErr: commitErr}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{tx: tx}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Test-Header", "success")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("success body"))
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
	require.Empty(t, w.
		Header().Get("X-Test-Header"))
	require.NotEqual(t, "success body",

		w.Body.String())
	require.True(
		t, tx.setProjectContext,
	)
}

// A caller repeats a refused request freely. A commit that was sent and not answered may be stored,
// and a caller told that it was refused starts the run twice.
func TestRLSTxMiddleware_CommitWithoutAnAnswerIsNotRefused(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name       string
		err        error
		wantStatus int
	}{
		{"DB-166 no answer in time may be stored", context.DeadlineExceeded, http.StatusServiceUnavailable},
		{"DB-166 a connection lost after the commit was sent may be stored", errors.New("unexpected EOF"), http.StatusServiceUnavailable},
		{"DB-166 a commit the server refused is not stored", &pgconn.PgError{Code: "57014"}, http.StatusTooManyRequests},
		{"DB-166 a commit that was never sent is not stored", retryableAdmissionErr{}, http.StatusTooManyRequests},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
			srv.txPool = fakeTxBeginner{tx: &fakeRLSTx{commitErr: tt.err}}
			handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("X-Test-Header", "success")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte("success body"))
			}))
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
			req = req.WithContext(context.WithValue(req.Context(), ctxProjectIDKey, "proj-1"))

			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)

			require.Equal(t, tt.wantStatus, w.Code, w.Body.String())
			require.Equal(t, "1", w.Header().Get("Retry-After"))
			require.Empty(t, w.Header().Get("X-Test-Header"))
			require.NotContains(t, w.Body.String(), "success body")
			require.Equal(t, tt.wantStatus == http.StatusServiceUnavailable, strings.Contains(w.Body.String(), "may or may not have been stored"))
		})
	}
}

// A commit that fails because the request context ended never committed, or its
// outcome is unknown. Either way the buffered success response must not be sent
// and the work must not be treated as committed.
func TestRLSTxMiddleware_CanceledCommitReturnsError(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name         string
		backpressure bool
		wantStatus   int
	}{
		{name: "REST-100 a canceled commit answers 503", backpressure: true, wantStatus: http.StatusServiceUnavailable},
		{name: "REST-100 a canceled commit answers 503 without backpressure", wantStatus: http.StatusServiceUnavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tx := &fakeRLSTx{commitErr: fmt.Errorf("timeout: %w", context.Canceled)}
			srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
			srv.txPool = fakeTxBeginner{tx: tx}
			if !tt.backpressure {
				srv.config = &config.Config{DBBackpressureDisabled: true}
			}
			var committed, rolledBack atomic.Bool
			handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				registerTxCompletionHooks(r.Context(),
					func(context.Context) { committed.Store(true) },
					func(context.Context) { rolledBack.Store(true) })
				w.Header().Set("X-Test-Header", "success")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte("success body"))
			}))
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
			req = req.WithContext(context.WithValue(req.Context(), ctxProjectIDKey, "proj-1"))

			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)

			require.Equal(t, tt.wantStatus, w.Code, w.Body.String())
			require.Empty(t, w.Header().Get("X-Test-Header"))
			require.NotContains(t, w.Body.String(), "success body")
			require.False(t, committed.Load(), "commit hooks ran for a failed commit")
			require.True(t, rolledBack.Load(), "rollback hooks did not run")
		})
	}
}

func TestRLSTxMiddleware_UsesAdmissionTimeoutForDatabaseBoundaries(t *testing.T) {
	t.Parallel()

	var beginDeadline capturedAdmissionDeadline
	var execDeadline capturedAdmissionDeadline
	var commitDeadline capturedAdmissionDeadline
	tx := &fakeRLSTx{
		execDeadline:   &execDeadline,
		commitDeadline: &commitDeadline,
	}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{
		tx:            tx,
		beginDeadline: &beginDeadline,
	}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code)
	requireAdmissionDeadline(t, beginDeadline)
	requireAdmissionDeadline(t, execDeadline)
	require.True(t, commitDeadline.ok)
	require.Greater(t, time.Until(commitDeadline.deadline), databaseAdmissionOperationTimeout,
		"a commit that was sent is waited for")
}

func TestRLSTxMiddleware_RetryableBeginFailureReturns429(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{
		beginErr: fmt.Errorf("begin transaction: %w", retryableAdmissionErr{}),
	}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, "1", w.Header().Get("Retry-After"))
}

func TestRLSTxMiddleware_DBBackpressureDisabledDoesNotReturn429(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.config = &config.Config{DBBackpressureDisabled: true}
	srv.txPool = fakeTxBeginner{
		beginErr: fmt.Errorf("begin transaction: %w", retryableAdmissionErr{}),
	}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.Empty(t, w.Header().Get("Retry-After"))
}

func TestRLSTxMiddleware_CanceledBeginFailureReturns429(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{
		beginErr: fmt.Errorf("begin transaction: %w", context.Canceled),
	}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, "1", w.Header().Get("Retry-After"))
}

func TestRLSTxMiddleware_ClosedConnectionBeginFailureReturns429(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{
		beginErr: errors.New("begin transaction: conn closed"),
	}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, "1", w.Header().Get("Retry-After"))
}

func TestRLSTxMiddleware_RetryableSetConfigFailureReturns429(t *testing.T) {
	t.Parallel()

	tx := &fakeRLSTx{
		execErr: fmt.Errorf("set project context: %w", retryableAdmissionErr{}),
	}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{tx: tx}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, "1", w.Header().Get("Retry-After"))
	require.True(t, tx.rollbackCalled)
}

func TestRLSTxMiddleware_ClosedConnectionSetConfigFailureReturns429(t *testing.T) {
	t.Parallel()

	tx := &fakeRLSTx{
		execErr: errors.New("set project context: use of closed network connection"),
	}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{tx: tx}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, "1", w.Header().Get("Retry-After"))
	require.True(t, tx.rollbackCalled)
}

func TestRLSTxMiddleware_PostgresTimeoutCommitFailureReturnsRetryable429(t *testing.T) {
	t.Parallel()

	tx := &fakeRLSTx{commitErr: &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{tx: tx}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, "1", w.Header().Get("Retry-After"))
}

func TestRLSTxMiddleware_SafeToRetryCommitFailureReturnsRetryable429(t *testing.T) {
	t.Parallel()

	tx := &fakeRLSTx{
		commitErr: fmt.Errorf("failed to deallocate cached statement(s): %w", retryableAdmissionErr{}),
	}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{tx: tx}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, "1", w.Header().Get("Retry-After"))
	require.True(t, tx.commitCalled)
}

func TestRLSTxMiddleware_ServerErrorResponseRollsBackWithoutCommit_REST101(t *testing.T) {
	t.Parallel()

	tx := &fakeRLSTx{commitErr: errors.New("commit should not run")}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{tx: tx}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		respondError(w, nil, http.StatusInternalServerError, "failed to enqueue run")
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.False(t, tx.commitCalled)
	require.True(t, tx.rollbackCalled)
	require.Contains(t, w.Body.String(), "failed to enqueue run")
}

func TestRLSTxMiddleware_ResponseBufferLimit(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name       string
		method     string
		wantBegins int32
	}{
		{name: "REST-182 an oversized write response rolls back", method: http.MethodPost, wantBegins: 1},
		{name: "REST-182 an oversized read response is refused", method: http.MethodGet},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tx := &fakeRLSTx{}
			var begins atomic.Int32
			srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
			srv.txPool = fakeTxBeginner{tx: tx, beginCount: &begins}
			handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(strings.Repeat("x", maxRLSBufferedResponseBytes+1)))
			}))
			req := httptest.NewRequestWithContext(t.Context(), tt.method, "/", nil)
			req = req.WithContext(context.WithValue(req.Context(), ctxProjectIDKey, "proj-1"))

			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)

			require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
			require.Equal(t, tt.wantBegins, begins.Load())
			require.False(t, tx.commitCalled)
			require.Equal(t, tt.wantBegins > 0, tx.rollbackCalled)
		})
	}
}

func TestRLSTxMiddleware_ReadsOpenNoTransaction(t *testing.T) {
	t.Parallel()

	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodOptions} {
		t.Run("REST-183 "+method+" opens no transaction", func(t *testing.T) {
			t.Parallel()
			var begins atomic.Int32
			srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
			srv.txPool = fakeTxBeginner{tx: &fakeRLSTx{}, beginCount: &begins}
			handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, inTx := store.TxFromContext(r.Context())
				assert.False(t, inTx)
				_, scoped := store.ContextAcrossProjects(r.Context())
				assert.True(t, scoped, "the read carries no row level security scope")
				w.Header().Set("X-Test-Header", "read")
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte("read body"))
			}))
			req := httptest.NewRequestWithContext(t.Context(), method, "/", nil)
			req = req.WithContext(context.WithValue(req.Context(), ctxProjectIDKey, "proj-1"))

			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)

			require.Zero(t, begins.Load())
			require.Equal(t, http.StatusAccepted, w.Code)
			require.Equal(t, "read", w.Header().Get("X-Test-Header"))
			require.Equal(t, "read body", w.Body.String())
		})
	}
}

// A pooled buffer must never carry one response into the next, and a buffer that
// grew past the pooled size is dropped.
func TestBufferedResponseWriter_Release(t *testing.T) {
	t.Parallel()

	t.Run("REST-182 a released buffer starts the next response empty", func(t *testing.T) {
		t.Parallel()

		for range 100 {
			first := newBufferedResponseWriter(maxRLSBufferedResponseBytes)
			_, err := first.Write([]byte("secret of one tenant"))
			require.NoError(t, err)
			first.release()
			first.release()

			second, third := newBufferedResponseWriter(maxRLSBufferedResponseBytes), newBufferedResponseWriter(maxRLSBufferedResponseBytes)
			require.Zero(t, second.body.Len())
			require.Zero(t, third.body.Len())
			require.NotSame(t, second.body, third.body)
			second.release()
			third.release()
		}
	})

	t.Run("REST-182 a large buffer is not kept", func(t *testing.T) {
		t.Parallel()

		large := newBufferedResponseWriter(maxRLSBufferedResponseBytes)
		_, err := large.Write(make([]byte, maxPooledResponseBytes+1))
		require.NoError(t, err)
		dropped := large.body
		large.release()
		require.Positive(t, dropped.Len(), "a buffer that is not pooled is left alone")
	})
}

func TestRLSTxMiddleware_AuditExportBypassesBufferedTransaction(t *testing.T) {
	t.Parallel()

	var beginCount atomic.Int32
	tx := &fakeRLSTx{commitErr: errors.New("should not commit")}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{tx: tx, beginCount: &beginCount}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("streamed audit export"))
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/audit-events/export", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)
	require.Equal(t, "streamed audit export",

		w.Body.String())
	require.EqualValues(t, 0, beginCount.
		Load())
}

func TestRLSTxMiddleware_WebhookTestBypassesBufferedTransaction(t *testing.T) {
	t.Parallel()

	var beginCount atomic.Int32
	tx := &fakeRLSTx{commitErr: errors.New("should not commit")}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	srv.txPool = fakeTxBeginner{tx: tx, beginCount: &beginCount}
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("webhook tested"))
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/webhook-subscriptions/test", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, "proj-1")
	req = req.WithContext(ctx)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)
	require.Equal(t, "webhook tested",

		w.Body.String())
	require.EqualValues(t, 0, beginCount.
		Load())
}

type fakeTxBeginner struct {
	tx            *fakeRLSTx
	beginCount    *atomic.Int32
	beginErr      error
	beginDeadline *capturedAdmissionDeadline
}

func (f fakeTxBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	if f.beginDeadline != nil {
		f.beginDeadline.capture(ctx)
	}
	if f.beginCount != nil {
		f.beginCount.Add(1)
	}
	if f.beginErr != nil {
		return nil, f.beginErr
	}
	return f.tx, nil
}

type fakeRLSTx struct {
	commitErr         error
	execErr           error
	execDeadline      *capturedAdmissionDeadline
	commitDeadline    *capturedAdmissionDeadline
	setProjectContext bool
	commitCalled      bool
	rollbackCalled    bool
}

func (f *fakeRLSTx) Begin(context.Context) (pgx.Tx, error) { return nil, errors.New("not implemented") }

func (f *fakeRLSTx) Commit(ctx context.Context) error {
	if f.commitDeadline != nil {
		f.commitDeadline.capture(ctx)
	}
	f.commitCalled = true
	return f.commitErr
}

func (f *fakeRLSTx) Rollback(context.Context) error {
	f.rollbackCalled = true
	return nil
}

func (f *fakeRLSTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, errors.New("not implemented")
}
func (f *fakeRLSTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }
func (f *fakeRLSTx) LargeObjects() pgx.LargeObjects                         { return pgx.LargeObjects{} }

func (f *fakeRLSTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, errors.New("not implemented")
}

func (f *fakeRLSTx) Exec(ctx context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	if f.execDeadline != nil {
		f.execDeadline.capture(ctx)
	}
	if sql == "SELECT set_config('app.current_project_id', $1, true)" {
		f.setProjectContext = true
	}
	if f.execErr != nil {
		return pgconn.CommandTag{}, f.execErr
	}
	return pgconn.CommandTag{}, nil
}

func (f *fakeRLSTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("not implemented")
}
func (f *fakeRLSTx) QueryRow(context.Context, string, ...any) pgx.Row { return nil }
func (f *fakeRLSTx) Conn() *pgx.Conn                                  { return nil }

type retryableAdmissionErr struct{}

func (retryableAdmissionErr) Error() string { return "conn closed" }
func (retryableAdmissionErr) SafeToRetry() bool {
	return true
}

type capturedAdmissionDeadline struct {
	deadline time.Time
	ok       bool
}

func (d *capturedAdmissionDeadline) capture(ctx context.Context) {
	d.deadline, d.ok = ctx.Deadline()
}

func requireAdmissionDeadline(t *testing.T, deadline capturedAdmissionDeadline) {
	t.Helper()

	require.True(t, deadline.ok, "expected admission context to have a deadline")
	require.LessOrEqual(t, time.Until(deadline.deadline), databaseAdmissionOperationTimeout)
}
