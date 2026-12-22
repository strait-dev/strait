package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/store"
)

// slotServer has a trigger pool of size connections, of which nothing else uses one.
func slotServer(t *testing.T, size int32) *Server {
	t.Helper()
	srv := &Server{dbGates: newPoolGates(t.Context(), ServerDeps{
		Config:             &config.Config{DBBackpressureMaxWait: 20 * time.Millisecond},
		PoolStatter:        newMockPoolStatter(0, size),
		TriggerPoolStatter: newMockPoolStatter(0, size),
	})}
	t.Cleanup(srv.dbGates.stop)
	return srv
}

func (g *poolGate) writesInFlight() int {
	lane := &g.admission.lanes[dbAdmissionWrite]
	lane.mu.Lock()
	defer lane.mu.Unlock()
	return lane.inflight
}

func TestDBSlot(t *testing.T) {
	t.Parallel()

	trigger := "/v2/jobs/" + gateJobID + "/trigger"
	serve := func(t *testing.T, srv *Server, path string, handler http.HandlerFunc) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		markTriggers(srv.dbBackpressure(handler)).ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil))
		return w
	}

	t.Run("DB-174 a trigger holds a slot only between take and give back", func(t *testing.T) {
		t.Parallel()
		srv := slotServer(t, 1)
		gate := srv.dbGates.trigger
		serve(t, srv, trigger, func(_ http.ResponseWriter, r *http.Request) {
			assert.Zero(t, gate.writesInFlight(), "authentication and the body wait without a slot")
			giveBack, err := dbSlotFrom(r.Context()).take(r.Context())
			if !assert.NoError(t, err) {
				return
			}
			assert.Equal(t, 1, gate.writesInFlight())

			beside := serve(t, srv, trigger, readsTheDatabase(srv))
			assert.Equal(t, http.StatusTooManyRequests, beside.Code)
			giveBack()
			giveBack()
			assert.Zero(t, gate.writesInFlight())
		})
		assert.Zero(t, gate.writesInFlight())
	})

	t.Run("DB-174 a trigger stands in line for a slot once, with its first statement", func(t *testing.T) {
		t.Parallel()
		srv := slotServer(t, 1)
		gate := srv.dbGates.trigger
		gate.admission.maxWait = 2 * time.Second
		_, verdict := gate.admission.acquire(t.Context(), dbAdmissionWrite)
		require.True(t, verdict.Admitted)
		ran := false
		started := time.Now()
		serve(t, srv, trigger, func(http.ResponseWriter, *http.Request) {
			ran = true
			assert.Zero(t, queued(gate.admission, dbAdmissionWrite))
		})
		assert.True(t, ran, "a trigger that the line has room for goes on to authenticate")
		assert.Less(t, time.Since(started), time.Second, "it waits for no slot before it needs one")
	})

	t.Run("DB-174 another write keeps its slot until it lends it", func(t *testing.T) {
		t.Parallel()
		srv := slotServer(t, 1)
		gate := srv.dbGates.api
		serve(t, srv, "/v2/jobs", func(_ http.ResponseWriter, r *http.Request) {
			slot := dbSlotFrom(r.Context())
			assert.Equal(t, 1, gate.writesInFlight())
			again, err := slot.take(r.Context())
			if !assert.NoError(t, err, "a request that has a slot waits for no second one") {
				return
			}
			again()
			assert.Equal(t, 1, gate.writesInFlight())
			slot.lend()
			assert.Zero(t, gate.writesInFlight())
			_, err = slot.take(r.Context())
			if !assert.NoError(t, err) {
				return
			}
			assert.Equal(t, 1, gate.writesInFlight())
		})
		assert.Zero(t, gate.writesInFlight(), "the end of the request gives back what the handler kept")
	})

	t.Run("DB-174 a request that left takes no slot again", func(t *testing.T) {
		t.Parallel()
		srv := slotServer(t, 1)
		serve(t, srv, trigger, func(w http.ResponseWriter, r *http.Request) {
			releaseDBAdmission(w)
			_, err := dbSlotFrom(r.Context()).take(r.Context())
			if !assert.NoError(t, err) {
				return
			}
			assert.Zero(t, srv.dbGates.trigger.writesInFlight())
		})
	})

	t.Run("DB-174 a slot refused after the start says why, and a caller who left is not a refusal", func(t *testing.T) {
		t.Parallel()
		srv := slotServer(t, 1)
		_, verdict := srv.dbGates.trigger.admission.acquire(t.Context(), dbAdmissionWrite)
		require.True(t, verdict.Admitted)
		slot := &dbSlot{gate: srv.dbGates.trigger, class: dbAdmissionWrite, record: func(context.Context, dbAdmissionVerdict) {}}

		_, err := slot.take(t.Context())
		var shed *dbShedError
		require.ErrorAs(t, err, &shed)
		assert.Equal(t, store.PoolTrigger, shed.pool)
		assert.True(t, isRetryableDatabaseAdmissionError(err))
		assert.False(t, commitOutcomeUnknown(err), "nothing was sent")
		w := httptest.NewRecorder()
		refuseWithoutConnection(srv, w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, trigger, nil), err)
		assert.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.NotEmpty(t, w.Header().Get(headerRetryAfter))

		gone, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = slot.take(gone)
		require.ErrorIs(t, err, context.Canceled)
		assert.NotErrorAs(t, err, &shed)
	})

	t.Run("DB-174 a lent slot does not make the line look fast", func(t *testing.T) {
		t.Parallel()
		srv := slotServer(t, 4)
		lane := &srv.dbGates.trigger.admission.lanes[dbAdmissionWrite]
		lane.mu.Lock()
		lane.service = time.Second
		lane.mu.Unlock()
		serve(t, srv, trigger, func(http.ResponseWriter, *http.Request) {})
		lane.mu.Lock()
		defer lane.mu.Unlock()
		assert.Equal(t, time.Second, lane.service)
	})
}
