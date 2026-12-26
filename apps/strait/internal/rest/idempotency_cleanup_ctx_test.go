package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// TestPanicCleanupRunsAfterContextCancel pins the panic-cleanup
// path: when the inner handler cancels its own request context and then
// panics, DeleteIdempotencyKey must still be invoked with a context that
// is NOT canceled. Otherwise the pending row is stuck for the full TTL
// and the caller cannot retry.
func TestPanicCleanupRunsAfterContextCancel(t *testing.T) {
	t.Parallel()

	var (
		mu                sync.Mutex
		deleteCalled      bool
		deleteCtxErr      error
		deleteCtxDeadline bool
	)

	ms := &APIStoreMock{
		TryAcquireIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
			return "acquired", 0, nil, nil, nil
		},
		DeleteIdempotencyKeyFunc: func(ctx context.Context, _ store.ProjectScope, _ string) (int64, error) {
			mu.Lock()
			defer mu.Unlock()
			deleteCalled = true
			deleteCtxErr = ctx.Err()
			_, deleteCtxDeadline = ctx.Deadline()
			return 1, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)

	handler := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// Cancel the inbound request context, then panic. The middleware
		// must not pass r.Context() to DeleteIdempotencyKey because it
		// would already be canceled.
		if cancel, ok := r.Context().Value(testCancelKey{}).(context.CancelFunc); ok {
			cancel()
		}
		panic("handler exploded")
	})
	wrapped := srv.idempotencyMiddleware(handler)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil)
	r.Header.Set("Idempotency-Key", "panic-cleanup-key")
	ctx := idempotencyTestCtx(r.Context(), "proj-1")
	cancellable, cancel := context.WithCancel(ctx)
	cancellable = context.WithValue(cancellable, testCancelKey{}, cancel)
	r = r.WithContext(cancellable)
	w := httptest.NewRecorder()

	defer func() {
		// Recover from the deliberate panic so the test continues.
		_ = recover()
	}()
	func() {
		defer func() { _ = recover() }()
		wrapped.ServeHTTP(w, r)
	}()

	mu.Lock()
	defer mu.Unlock()
	require.True(
		t, deleteCalled,
	)
	require.NoError(t, deleteCtxErr)
	require.True(
		t, deleteCtxDeadline,
	)
}

func TestPanicCleanupStripsRequestTransactionFromDetachedContext_REST046(t *testing.T) {
	t.Parallel()

	var (
		mu         sync.Mutex
		deleteTxOK bool
	)

	ms := &APIStoreMock{
		TryAcquireIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
			return "acquired", 0, nil, nil, nil
		},
		DeleteIdempotencyKeyFunc: func(ctx context.Context, _ store.ProjectScope, _ string) (int64, error) {
			mu.Lock()
			defer mu.Unlock()
			_, deleteTxOK = store.TxFromContext(ctx)
			return 1, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)

	handler := http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		panic("handler exploded")
	})
	wrapped := srv.idempotencyMiddleware(handler)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil)
	r.Header.Set("Idempotency-Key", "panic-cleanup-tx")
	ctx := store.ContextWithTx(idempotencyTestCtx(r.Context(), "proj-1"), &idempotencyCleanupTx{})
	r = r.WithContext(ctx)
	w := httptest.NewRecorder()

	func() {
		defer func() { _ = recover() }()
		wrapped.ServeHTTP(w, r)
	}()

	mu.Lock()
	defer mu.Unlock()
	require.False(t, deleteTxOK)
}

// TestNonSuccessCleanupSurvivesTimeout_REST047 verifies the non-2xx
// cleanup branch: when the handler returns a 500 after the request
// context has been canceled (e.g. timeout middleware fired), the
// DeleteIdempotencyKey call must still execute against a live ctx.
func TestNonSuccessCleanupSurvivesTimeout_REST047(t *testing.T) {
	t.Parallel()

	var (
		mu           sync.Mutex
		deleteCalled bool
		deleteCtxErr error
	)

	ms := &APIStoreMock{
		TryAcquireIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
			return "acquired", 0, nil, nil, nil
		},
		DeleteIdempotencyKeyFunc: func(ctx context.Context, _ store.ProjectScope, _ string) (int64, error) {
			mu.Lock()
			defer mu.Unlock()
			deleteCalled = true
			deleteCtxErr = ctx.Err()
			return 1, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cancel, ok := r.Context().Value(testCancelKey{}).(context.CancelFunc); ok {
			cancel()
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"boom"}`))
	})
	wrapped := srv.idempotencyMiddleware(handler)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil)
	r.Header.Set("Idempotency-Key", "non-success-cleanup")
	ctx := idempotencyTestCtx(r.Context(), "proj-1")
	cancellable, cancel := context.WithCancel(ctx)
	cancellable = context.WithValue(cancellable, testCancelKey{}, cancel)
	r = r.WithContext(cancellable)
	w := httptest.NewRecorder()

	wrapped.ServeHTTP(w, r)

	mu.Lock()
	defer mu.Unlock()
	require.True(
		t, deleteCalled,
	)
	require.NoError(t, deleteCtxErr)
}

// TestCleanupBoundsCleanupDuration is the adversarial guard:
// DeleteIdempotencyKey must complete within the configured cleanup timeout
// even when the store blocks indefinitely. The cleanup timeout protects
// shutdown ordering and prevents leaking goroutines on a wedged store.
func TestCleanupBoundsCleanupDuration(t *testing.T) {
	t.Parallel()

	cleanupTimeout := 100 * time.Millisecond
	deleteCh := make(chan struct{})
	deadlineCh := make(chan time.Duration, 1)

	ms := &APIStoreMock{
		TryAcquireIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
			return "acquired", 0, nil, nil, nil
		},
		DeleteIdempotencyKeyFunc: func(ctx context.Context, _ store.ProjectScope, _ string) (int64, error) {
			deadline, ok := ctx.Deadline()
			if ok {
				deadlineCh <- time.Until(deadline)
			} else {
				deadlineCh <- 0
			}
			<-ctx.Done()
			close(deleteCh)
			return 0, ctx.Err()
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, nil)
	srv.config.IdempotencyCleanupTimeout = cleanupTimeout

	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	wrapped := srv.idempotencyMiddleware(handler)

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil)
	r.Header.Set("Idempotency-Key", "blocking-cleanup")
	r = r.WithContext(idempotencyTestCtx(r.Context(), "proj-1"))
	w := httptest.NewRecorder()

	start := time.Now()
	wrapped.ServeHTTP(w, r)
	select {
	case <-deleteCh:
	case <-time.After(2 * time.Second):
		require.Failf(t, "test failure", "DeleteIdempotencyKey did not return within 2s; cleanup timeout missing")
	}
	elapsed := time.Since(start)
	require.LessOrEqual(t,
		elapsed, 2*
			time.Second)

	select {
	case d := <-deadlineCh:
		if d <= 0 || d > cleanupTimeout {
			require.Failf(t, "test failure",

				"cleanup deadline = %v, want a finite positive value <= %v", d, cleanupTimeout)
		}
	default:
		require.Fail(t, "cleanup ctx had no deadline")
	}
}

// TestSuccessCompletionRunsInsideRLSTx pins that a 2xx result is saved on the
// request transaction before it commits, so the key result and the work it
// describes commit together (DUR-079).
func TestSuccessCompletionRunsInsideRLSTx(t *testing.T) {
	t.Parallel()

	tx := &rlsFakeTx{}
	var completeBeforeCommit, completeOnRequestTx bool
	ms := &APIStoreMock{
		TryAcquireIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
			return "acquired", 0, nil, nil, nil
		},
		CompleteIdempotencyKeyFunc: func(ctx context.Context, _ store.ProjectScope, _ string, _ int, _ http.Header, _ []byte) error {
			completeBeforeCommit = tx.commitCalls == 0
			_, completeOnRequestTx = store.TxFromContext(ctx)
			return nil
		},
		DeleteIdempotencyKeyFunc: func(context.Context, store.ProjectScope, string) (int64, error) {
			require.Fail(t,

				"DeleteIdempotencyKey should not run on committed success")
			return 0, nil
		},
	}
	srv := &Server{store: ms, txPool: &rlsFakeTxBeginner{tx: tx}}
	handler := srv.rlsTxMiddleware(srv.idempotencyMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil)
	r.Header.Set("Idempotency-Key", "complete-after-commit")
	r = r.WithContext(idempotencyTestCtx(r.Context(), "proj-1"))
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusCreated,

		w.Code)
	require.Equal(t, 1, tx.
		commitCalls)
	require.True(t, completeBeforeCommit, "the key result must be saved before the request transaction commits")
	require.True(t, completeOnRequestTx, "the key result must be saved on the request transaction")
}

// TestSuccessKeyIsNotReleasedOutsideTheTxWhenRLSTxCommitFails_REST064 pins that a
// failed commit needs no separate release: the pending row and the key result
// were written on the request transaction and roll back with it.
func TestSuccessKeyIsNotReleasedOutsideTheTxWhenRLSTxCommitFails_REST064(t *testing.T) {
	t.Parallel()

	tx := &rlsFakeTx{commitErr: errors.New("commit failed")}
	var deleteCalled bool
	ms := &APIStoreMock{
		TryAcquireIdempotencyKeyFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
			return "acquired", 0, nil, nil, nil
		},
		CompleteIdempotencyKeyFunc: func(context.Context, store.ProjectScope, string, int, http.Header, []byte) error {
			return nil
		},
		DeleteIdempotencyKeyFunc: func(ctx context.Context, _ store.ProjectScope, _ string) (int64, error) {
			if _, onTx := store.TxFromContext(ctx); !onTx {
				deleteCalled = true
			}
			return 1, nil
		},
	}
	srv := &Server{store: ms, txPool: &rlsFakeTxBeginner{tx: tx}}
	handler := srv.rlsTxMiddleware(srv.idempotencyMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil)
	r.Header.Set("Idempotency-Key", "cleanup-after-commit-fail")
	r = r.WithContext(idempotencyTestCtx(r.Context(), "proj-1"))
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.False(t, deleteCalled, "a detached delete cannot see the uncommitted row and must not be relied on")
}

type testCancelKey struct{}

type idempotencyCleanupTx struct {
	pgx.Tx
}
