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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rollbackProbeTx records the state of the context each Rollback receives. A
// real pgx rollback on a canceled context fails and kills the connection, so
// the contract under test is what the middleware hands to Rollback.
type rollbackProbeTx struct {
	pgx.Tx

	execErr error

	mu        sync.Mutex
	rollbacks []rollbackProbe
}

type rollbackProbe struct {
	err         error
	hasDeadline bool
	remaining   time.Duration
}

func (p *rollbackProbeTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, p.execErr
}

func (p *rollbackProbeTx) Commit(context.Context) error { return nil }

func (p *rollbackProbeTx) Rollback(ctx context.Context) error {
	deadline, ok := ctx.Deadline()
	probe := rollbackProbe{err: ctx.Err(), hasDeadline: ok}
	if ok {
		probe.remaining = time.Until(deadline)
	}
	p.mu.Lock()
	p.rollbacks = append(p.rollbacks, probe)
	p.mu.Unlock()
	return nil
}

func (p *rollbackProbeTx) recorded() []rollbackProbe {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]rollbackProbe(nil), p.rollbacks...)
}

type rollbackProbeBeginner struct{ tx *rollbackProbeTx }

func (b rollbackProbeBeginner) Begin(context.Context) (pgx.Tx, error) { return b.tx, nil }

func TestDUR310_RLSRollbackDoesNotRideTheRequestContext(t *testing.T) {
	t.Parallel()

	serve := func(t *testing.T, tx *rollbackProbeTx, next http.HandlerFunc, cancelBeforeServe bool) {
		t.Helper()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		srv.txPool = rollbackProbeBeginner{tx: tx}
		handler := srv.rlsTxMiddleware(next)

		ctx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxProjectIDKey, "proj-1"))
		t.Cleanup(cancel)
		if cancelBeforeServe {
			cancel()
		}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil).WithContext(ctx)
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}

	requireDetachedRollback := func(t *testing.T, tx *rollbackProbeTx) {
		t.Helper()
		got := tx.recorded()
		require.Len(t, got, 1, "the transaction is rolled back exactly once")
		require.NoError(t, got[0].err, "the rollback context is not canceled")
		assert.True(t, got[0].hasDeadline, "the rollback is bounded")
		assert.LessOrEqual(t, got[0].remaining, txRollbackTimeout)
	}

	t.Run("DUR-310 a server error after the client went away still rolls back on a live context", func(t *testing.T) {
		t.Parallel()
		tx := &rollbackProbeTx{}
		var cancel context.CancelFunc
		ctx, c := context.WithCancel(context.WithValue(context.Background(), ctxProjectIDKey, "proj-1"))
		cancel = c
		defer cancel()

		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		srv.txPool = rollbackProbeBeginner{tx: tx}
		handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			cancel()
			w.WriteHeader(http.StatusInternalServerError)
		}))
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil).WithContext(ctx)
		handler.ServeHTTP(httptest.NewRecorder(), req)

		requireDetachedRollback(t, tx)
	})

	t.Run("DUR-310 an oversized response after the client went away still rolls back on a live context", func(t *testing.T) {
		t.Parallel()
		tx := &rollbackProbeTx{}
		ctx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxProjectIDKey, "proj-1"))
		defer cancel()

		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		srv.txPool = rollbackProbeBeginner{tx: tx}
		handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			cancel()
			_, _ = w.Write(make([]byte, maxRLSBufferedResponseBytes+1))
		}))
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil).WithContext(ctx)
		handler.ServeHTTP(httptest.NewRecorder(), req)

		requireDetachedRollback(t, tx)
	})

	t.Run("DUR-310 a failed set_config on a canceled request still rolls back on a live context", func(t *testing.T) {
		t.Parallel()
		tx := &rollbackProbeTx{execErr: errors.New("set_config failed")}
		serve(t, tx, func(http.ResponseWriter, *http.Request) {}, true)

		requireDetachedRollback(t, tx)
	})
}
