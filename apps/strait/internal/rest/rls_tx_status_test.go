package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
)

// serveRLSTxWithStatus sends one write through rlsTxMiddleware to a handler that
// answers status, and returns the transaction it ran in and what the caller saw.
func serveRLSTxWithStatus(t *testing.T, status int, handler func(w http.ResponseWriter, r *http.Request)) (*rlsFakeTx, *httptest.ResponseRecorder) {
	t.Helper()
	tx := &rlsFakeTx{}
	srv := &Server{txPool: &rlsFakeTxBeginner{tx: tx}, store: &APIStoreMock{}}
	wrapped := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handler != nil {
			handler(w, r)
		}
		w.WriteHeader(status)
	}))

	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs", nil)
	r = r.WithContext(context.WithValue(r.Context(), ctxProjectIDKey, "proj-123"))
	w := httptest.NewRecorder()
	wrapped.ServeHTTP(w, r)
	return tx, w
}

func TestRLSTxMiddleware_RollsBackEveryClientError_REST212(t *testing.T) {
	t.Parallel()
	for _, status := range []int{
		http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound,
		http.StatusConflict, http.StatusUnprocessableEntity, http.StatusTooManyRequests, 499,
	} {
		t.Run("REST-212 status "+strconv.Itoa(status), func(t *testing.T) {
			t.Parallel()
			tx, w := serveRLSTxWithStatus(t, status, nil)
			assert.Equal(t, 1, tx.rollbackCalls, "the refused request's writes are undone")
			assert.Zero(t, tx.commitCalls)
			assert.Equal(t, status, w.Code, "the refusal reaches the caller unchanged")
		})
	}
}

func TestRLSTxMiddleware_CommitsSuccessAndRedirect_REST213(t *testing.T) {
	t.Parallel()
	for _, status := range []int{
		http.StatusOK, http.StatusCreated, http.StatusAccepted, http.StatusNoContent,
		http.StatusMovedPermanently, http.StatusFound, http.StatusNotModified,
	} {
		t.Run("REST-213 status "+strconv.Itoa(status), func(t *testing.T) {
			t.Parallel()
			tx, w := serveRLSTxWithStatus(t, status, nil)
			assert.Equal(t, 1, tx.commitCalls)
			assert.Zero(t, tx.rollbackCalls)
			assert.Equal(t, status, w.Code)
		})
	}
}

func TestRLSTxMiddleware_ServerErrorRollsBackUnlessTheHandlerKeepsIt_REST213(t *testing.T) {
	t.Parallel()

	t.Run("REST-213 a 5xx rolls back", func(t *testing.T) {
		t.Parallel()
		tx, w := serveRLSTxWithStatus(t, http.StatusInternalServerError, nil)
		assert.Equal(t, 1, tx.rollbackCalls)
		assert.Zero(t, tx.commitCalls)
		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})

	t.Run("REST-213 a 5xx from a handler that keeps its writes commits", func(t *testing.T) {
		t.Parallel()
		tx, w := serveRLSTxWithStatus(t, http.StatusServiceUnavailable, func(_ http.ResponseWriter, r *http.Request) {
			commitRequestTxOnServerError(r.Context())
		})
		assert.Equal(t, 1, tx.commitCalls)
		assert.Zero(t, tx.rollbackCalls)
		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	})

	t.Run("REST-213 the keep-writes mark does not rescue a 4xx", func(t *testing.T) {
		t.Parallel()
		tx, _ := serveRLSTxWithStatus(t, http.StatusConflict, func(_ http.ResponseWriter, r *http.Request) {
			commitRequestTxOnServerError(r.Context())
		})
		assert.Equal(t, 1, tx.rollbackCalls, "a refusal is never committed")
		assert.Zero(t, tx.commitCalls)
	})
}

func TestRLSTxMiddleware_RollbackRunsTheAfterRollbackHooks_REST212(t *testing.T) {
	t.Parallel()
	var committed, rolledBack int
	tx, _ := serveRLSTxWithStatus(t, http.StatusUnprocessableEntity, func(_ http.ResponseWriter, r *http.Request) {
		registered := registerTxCompletionHooks(r.Context(),
			func(context.Context) { committed++ },
			func(context.Context) { rolledBack++ })
		assert.True(t, registered)
	})
	assert.Equal(t, 1, tx.rollbackCalls)
	assert.Zero(t, committed, "work that waits for the commit does not run for a refusal")
	assert.Equal(t, 1, rolledBack, "work that undoes a pre-commit side effect runs")
}
