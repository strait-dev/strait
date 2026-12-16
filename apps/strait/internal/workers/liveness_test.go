package workers

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// recordingLivenessStore keeps what each flush wrote. missing names worker IDs
// that have no row.
type recordingLivenessStore struct {
	mu         sync.Mutex
	flushes    [][]store.WorkerLiveness
	registered []*domain.Worker
	missing    map[string]bool
	// moved are the workers whose row names another gateway.
	moved map[string]bool
	err   error
	// refused are the workers whose row the database does not store, and so no statement with it.
	refused map[string]bool
	// flushing and release make a flush wait inside the store.
	flushing chan struct{}
	release  chan struct{}
}

func (r *recordingLivenessStore) FlushWorkerLiveness(_ context.Context, _ string, workers []store.WorkerLiveness) (written, moved []store.ActiveWorkerRef, err error) {
	if r.flushing != nil {
		r.flushing <- struct{}{}
		<-r.release
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return nil, nil, r.err
	}
	if slices.ContainsFunc(workers, func(w store.WorkerLiveness) bool { return r.refused[w.WorkerID] }) {
		return nil, nil, fmt.Errorf("flush worker liveness: %w", &pgconn.PgError{Code: "22021"})
	}
	r.flushes = append(r.flushes, append([]store.WorkerLiveness(nil), workers...))
	for i := range workers {
		w := &workers[i]
		ref := store.ActiveWorkerRef{WorkerID: w.WorkerID, ProjectID: w.ProjectID}
		switch {
		case r.moved[w.WorkerID]:
			moved = append(moved, ref)
		case !r.missing[w.WorkerID]:
			written = append(written, ref)
		}
	}
	return written, moved, nil
}

func (r *recordingLivenessStore) RegisterWorker(_ context.Context, w *domain.Worker) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := *w
	r.registered = append(r.registered, &cp)
	return nil
}

func (r *recordingLivenessStore) calls() [][]store.WorkerLiveness {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]store.WorkerLiveness(nil), r.flushes...)
}

// recordingConnectionLimit keeps each renewal call. fail names reservations
// whose renewal fails.
type recordingConnectionLimit struct {
	mu    sync.Mutex
	calls [][]domain.WorkerConnectionRef
	fail  map[string]bool
}

func (r *recordingConnectionLimit) ReserveConnection(context.Context, domain.WorkerConnectionRef, time.Duration) (domain.WorkerConnection, error) {
	return domain.WorkerConnection{Release: func() {}}, nil
}

func (r *recordingConnectionLimit) RenewConnections(_ context.Context, refs []domain.WorkerConnectionRef, _ time.Duration) []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, append([]domain.WorkerConnectionRef(nil), refs...))
	errs := make([]error, len(refs))
	for i, ref := range refs {
		if r.fail[ref.ReservationID] {
			errs[i] = errors.New("reservation refused")
		}
	}
	return errs
}

func livenessWorker(id, reservationID string, now time.Time) *ConnectedWorker {
	w := makeWorker(id, "project-1", "key-1", []string{"critical", "default"}, 4)
	w.Hostname, w.SDKVersion = "host-a", "v1.2.3"
	w.live = newStreamLiveness(reservationID, w.Status, now)
	return w
}

func TestWorkerLiveness(t *testing.T) {
	t.Parallel()

	const lease = 90 * time.Second
	const slotLease = maxStreamSlotLease
	const seenEvery = 15 * time.Second
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	setup := func(t *testing.T, st *recordingLivenessStore, limit ConnectionLimit, ids ...string) (*ConnectionRegistry, *workerLiveness) {
		t.Helper()
		registry := NewConnectionRegistry()
		for _, id := range ids {
			require.NoError(t, registry.Register(livenessWorker(id, "reservation-"+id, start)))
		}
		return registry, newWorkerLiveness(registry, st, limit, lease, seenEvery)
	}

	t.Run("WRK-066 heartbeats of many workers are one write, and a quiet interval writes nothing", func(t *testing.T) {
		t.Parallel()
		st := &recordingLivenessStore{}
		registry, liveness := setup(t, st, nil, "b", "a")

		liveness.flush(t.Context(), start.Add(2*time.Second))
		require.Empty(t, st.calls())

		registry.recordHeartbeat("project-1", "a", start.Add(3*time.Second))
		registry.recordHeartbeat("project-1", "b", start.Add(3500*time.Millisecond))
		liveness.flush(t.Context(), start.Add(4*time.Second))
		liveness.flush(t.Context(), start.Add(6*time.Second))

		calls := st.calls()
		require.Len(t, calls, 1)
		assert.Equal(t, []store.WorkerLiveness{
			{WorkerID: "a", ProjectID: "project-1", Status: "active", LeaseExpiresAt: start.Add(3*time.Second + lease).Local(), APIKeyID: "key-1"},
			{WorkerID: "b", ProjectID: "project-1", Status: "active", LeaseExpiresAt: start.Add(3500*time.Millisecond + lease).Local(), APIKeyID: "key-1"},
		}, calls[0])
	})

	t.Run("WRK-067 the lease counts from the heartbeat, so a late flush does not extend it", func(t *testing.T) {
		t.Parallel()
		st := &recordingLivenessStore{}
		registry, liveness := setup(t, st, nil, "a")

		registry.recordHeartbeat("project-1", "a", start.Add(time.Second))
		liveness.flush(t.Context(), start.Add(14*time.Second))

		calls := st.calls()
		require.Len(t, calls, 1)
		assert.True(t, calls[0][0].LeaseExpiresAt.Equal(start.Add(time.Second+lease)))
	})

	t.Run("WRK-077 a connected worker is marked seen once per sync interval without heartbeats", func(t *testing.T) {
		t.Parallel()
		st := &recordingLivenessStore{}
		_, liveness := setup(t, st, nil, "a")

		for elapsed := 2 * time.Second; elapsed <= 32*time.Second; elapsed += 2 * time.Second {
			liveness.flush(t.Context(), start.Add(elapsed))
		}

		calls := st.calls()
		require.Len(t, calls, 2)
		assert.True(t, calls[0][0].Seen)
		assert.True(t, calls[1][0].Seen)
		assert.True(t, calls[1][0].LeaseExpiresAt.Equal(start.Add(lease)), "seeing a worker must not renew its lease")
	})

	t.Run("WRK-066 a failed flush is written again and keeps the stream", func(t *testing.T) {
		t.Parallel()
		st := &recordingLivenessStore{err: errors.New("database down")}
		registry, liveness := setup(t, st, nil, "a")
		registry.recordHeartbeat("project-1", "a", start.Add(time.Second))

		liveness.flush(t.Context(), start.Add(2*time.Second))
		st.err = nil
		liveness.flush(t.Context(), start.Add(4*time.Second))

		calls := st.calls()
		require.Len(t, calls, 1)
		assert.True(t, calls[0][0].LeaseExpiresAt.Equal(start.Add(time.Second+lease)))
		assert.Len(t, registry.Snapshot(), 1)
	})

	t.Run("WRK-077 a connected worker with no row gets one, then its lease", func(t *testing.T) {
		t.Parallel()
		st := &recordingLivenessStore{missing: map[string]bool{"a": true}}
		registry, liveness := setup(t, st, nil, "a")
		registry.recordHeartbeat("project-1", "a", start.Add(time.Second))

		liveness.flush(t.Context(), start.Add(2*time.Second))
		require.Equal(t, []*domain.Worker{{
			ID: "a", ProjectID: "project-1", QueueName: "critical", Hostname: "host-a",
			Version: "v1.2.3", Status: domain.WorkerStatusActive,
			Queues: []string{"critical", "default"}, SlotsTotal: 4, RegistrationID: registry.Snapshot()[0].registration,
			APIKeyID: "key-1",
		}}, st.registered)

		delete(st.missing, "a")
		liveness.flush(t.Context(), start.Add(4*time.Second))
		calls := st.calls()
		require.Len(t, calls, 2)
		assert.True(t, calls[1][0].LeaseExpiresAt.Equal(start.Add(time.Second+lease)))
	})

	t.Run("WRK-047 reservations are renewed together at a third of their lease, without heartbeats", func(t *testing.T) {
		t.Parallel()
		limit := &recordingConnectionLimit{}
		_, liveness := setup(t, &recordingLivenessStore{}, limit, "a", "b")

		liveness.flush(t.Context(), start.Add(slotLease/3-time.Second))
		require.Empty(t, limit.calls)

		liveness.flush(t.Context(), start.Add(slotLease/3))
		liveness.flush(t.Context(), start.Add(slotLease/3+2*time.Second))
		require.Len(t, limit.calls, 1)
		assert.ElementsMatch(t, []domain.WorkerConnectionRef{
			{ProjectID: "project-1", APIKeyID: "key-1", ReservationID: "reservation-a"},
			{ProjectID: "project-1", APIKeyID: "key-1", ReservationID: "reservation-b"},
		}, limit.calls[0])
	})

	t.Run("WRK-165 a renewal that fails past the lease closes only that stream with a typed reason", func(t *testing.T) {
		t.Parallel()
		limit := &recordingConnectionLimit{fail: map[string]bool{"reservation-a": true}}
		registry, liveness := setup(t, &recordingLivenessStore{}, limit, "a", "b")

		assert.Equal(t, start.Add(slotLease), liveness.flush(t.Context(), start.Add(slotLease/3)), "the flush says when the lease ends")
		for _, w := range registry.Snapshot() {
			select {
			case <-w.abortCh:
				assert.Failf(t, "stream closed", "worker %s while its lease runs", w.WorkerID)
			default:
			}
		}
		liveness.flush(t.Context(), start.Add(slotLease))

		for _, w := range registry.Snapshot() {
			select {
			case <-w.abortCh:
				assert.Equal(t, "a", w.WorkerID)
				require.ErrorIs(t, w.abortReason(), errWorkerConnectionRenewalFailed)
			default:
				assert.Equal(t, "b", w.WorkerID)
			}
		}
	})

	t.Run("WRK-107 cleanup waits for a flush that already read the stream", func(t *testing.T) {
		t.Parallel()
		st := &recordingLivenessStore{flushing: make(chan struct{}), release: make(chan struct{})}
		registry, liveness := setup(t, st, nil, "a")
		registry.recordHeartbeat("project-1", "a", start.Add(time.Second))
		var wg sync.WaitGroup
		wg.Go(func() { liveness.flush(t.Context(), start.Add(2*time.Second)) })
		<-st.flushing

		quiesced := make(chan struct{})
		wg.Go(func() {
			liveness.quiesce()
			close(quiesced)
		})
		select {
		case <-quiesced:
			t.Fatal("quiesce returned while a flush was writing")
		case <-time.After(50 * time.Millisecond):
		}
		close(st.release)
		<-quiesced
		wg.Wait()
	})
}

func TestHandleHeartbeat(t *testing.T) {
	t.Parallel()

	t.Run("WRK-066 a heartbeat is recorded in memory and reaches no store", func(t *testing.T) {
		t.Parallel()
		registry := NewConnectionRegistry()
		w := livenessWorker("a", "reservation-a", time.Unix(0, 0))
		require.NoError(t, registry.Register(w))
		limit := &recordingConnectionLimit{}
		svc := &workerService{registry: registry, connectionLimit: limit}
		before := time.Now()

		svc.handleHeartbeat("a", "project-1", &workerv1.Heartbeat{})

		assert.GreaterOrEqual(t, w.live.heartbeatAt.Load(), before.UnixNano())
		assert.Empty(t, limit.calls)
	})

	t.Run("WRK-155 a heartbeat touches only the stream of its own project", func(t *testing.T) {
		t.Parallel()
		registry := NewConnectionRegistry()
		w := livenessWorker("a", "", time.Unix(0, 0))
		require.NoError(t, registry.Register(w))

		(&workerService{registry: registry}).handleHeartbeat("a", "project-2", &workerv1.Heartbeat{})

		assert.Equal(t, time.Unix(0, 0).UnixNano(), w.live.heartbeatAt.Load())
	})
}

func TestLivenessFlushWithARowTheDatabaseRefuses(t *testing.T) {
	t.Parallel()
	connect := func(t *testing.T, workers int) *ConnectionRegistry {
		t.Helper()
		registry := NewConnectionRegistry()
		for i := range workers {
			require.NoError(t, registry.Register(&ConnectedWorker{
				WorkerID: fmt.Sprintf("w%03d", i), ProjectID: "project", Queues: []string{"default"},
				SlotsTotal: 1, SlotsAvailable: 1, Status: "active", abortCh: make(chan struct{}),
			}))
		}
		return registry
	}
	later := func() time.Time { return time.Now().Add(time.Hour) }

	t.Run("WRK-253 the rows of all other workers are written", func(t *testing.T) {
		t.Parallel()
		registry := connect(t, 200)
		st := &recordingLivenessStore{refused: map[string]bool{"w007": true, "w150": true}}
		newWorkerLiveness(registry, st, nil, time.Minute, time.Second).flushRows(t.Context(), registry.Snapshot(), later())
		written := map[string]int{}
		for _, flush := range st.calls() {
			for _, w := range flush {
				written[w.WorkerID]++
			}
		}
		assert.Len(t, written, 198)
		for id, times := range written {
			assert.Equal(t, 1, times, id)
		}
		assert.Empty(t, st.registered, "a refused row is not one that is missing")
	})
	t.Run("WRK-253 a database that is away is asked once", func(t *testing.T) {
		t.Parallel()
		registry := connect(t, 4)
		st := &failingLivenessStore{err: errors.New("connection refused")}
		newWorkerLiveness(registry, st, nil, time.Minute, time.Second).flushRows(t.Context(), registry.Snapshot(), later())
		assert.Equal(t, 1, st.flushes)
	})
}

// failingLivenessStore counts the flushes it fails.
type failingLivenessStore struct {
	recordingLivenessStore

	err     error
	flushes int
}

func (f *failingLivenessStore) FlushWorkerLiveness(context.Context, string, []store.WorkerLiveness) (written, moved []store.ActiveWorkerRef, err error) {
	f.flushes++
	return nil, nil, f.err
}
