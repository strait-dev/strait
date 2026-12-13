package workers

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/domain"
)

// cappedConnectionLimit is a ConnectionLimit with a per-project cap. cap < 0
// means unlimited. It counts live reservations so tests can assert none leak.
type cappedConnectionLimit struct {
	mu      sync.Mutex
	caps    map[string]int
	live    map[string]map[string]struct{}
	granted atomic.Int32
}

func newCappedConnectionLimit(caps map[string]int) *cappedConnectionLimit {
	return &cappedConnectionLimit{caps: caps, live: map[string]map[string]struct{}{}}
}

// streamCapReached is a refusal by a limit, as the usage module reports one.
type streamCapReached struct{ limit int }

func (e *streamCapReached) Error() string { return "worker connection limit reached" }

func (e *streamCapReached) OverLimit() (kind string, limit int64) { return "workers", int64(e.limit) }

func (c *cappedConnectionLimit) ReserveConnection(_ context.Context, ref domain.WorkerConnectionRef, _ time.Duration) (domain.WorkerConnection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	limit, ok := c.caps[ref.ProjectID]
	if !ok {
		limit = -1
	}
	if c.live[ref.ProjectID] == nil {
		c.live[ref.ProjectID] = map[string]struct{}{}
	}
	if limit >= 0 && len(c.live[ref.ProjectID]) >= limit {
		return domain.WorkerConnection{}, &streamCapReached{limit: limit}
	}
	c.granted.Add(1)
	c.live[ref.ProjectID][ref.ReservationID] = struct{}{}
	return domain.WorkerConnection{Release: func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.live[ref.ProjectID], ref.ReservationID)
	}}, nil
}

func (c *cappedConnectionLimit) RenewConnections(_ context.Context, refs []domain.WorkerConnectionRef, _ time.Duration) []error {
	return make([]error, len(refs))
}

func (c *cappedConnectionLimit) liveCount(projectID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.live[projectID])
}

func TestReserveWorkerConnection(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("WRK-041 with no connection limit every worker connects and no reservation is held", func(t *testing.T) {
		t.Parallel()

		s := &workerService{}

		connection, err := s.reserveWorkerConnection(ctx, projectKey("proj-1"))

		require.NoError(t, err)
		assert.Empty(t, connection.reservationID)
		require.NotNil(t, connection.release)
		assert.NotPanics(t, connection.release)
	})

	t.Run("WRK-041 below the project limit a worker connects with a reservation", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"proj-1": 2})
		s := &workerService{connectionLimit: limit}

		connection, err := s.reserveWorkerConnection(ctx, projectKey("proj-1"))

		require.NoError(t, err)
		assert.NotEmpty(t, connection.reservationID)
		assert.Equal(t, 1, limit.liveCount("proj-1"))
		connection.release()
		assert.Zero(t, limit.liveCount("proj-1"))
	})

	t.Run("WRK-041 at the project limit the next worker is refused with resource exhausted", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"proj-1": 1})
		s := &workerService{connectionLimit: limit}
		_, err := s.reserveWorkerConnection(ctx, projectKey("proj-1"))
		require.NoError(t, err)

		connection, err := s.reserveWorkerConnection(ctx, projectKey("proj-1"))

		require.Error(t, err)
		assert.Equal(t, codes.ResourceExhausted, status.Code(err))
		assert.Empty(t, connection.reservationID)
		assert.Equal(t, 1, limit.liveCount("proj-1"))
	})

	t.Run("WRK-041 a project with no limit never blocks", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"proj-capped": 1})
		s := &workerService{connectionLimit: limit}

		for range 50 {
			_, err := s.reserveWorkerConnection(ctx, projectKey("proj-open"))
			require.NoError(t, err)
		}

		assert.Equal(t, 50, limit.liveCount("proj-open"))
	})

	t.Run("WRK-042 two workers race for the last slot and exactly one connects", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"proj-1": 1})
		s := &workerService{connectionLimit: limit}

		var wg sync.WaitGroup
		var ok, refused atomic.Int32
		for range 20 {
			wg.Go(func() {
				if _, err := s.reserveWorkerConnection(ctx, projectKey("proj-1")); err != nil {
					refused.Add(1)
					return
				}
				ok.Add(1)
			})
		}
		wg.Wait()

		assert.Equal(t, int32(1), ok.Load())
		assert.Equal(t, int32(19), refused.Load())
		assert.Equal(t, 1, limit.liveCount("proj-1"))
	})

	t.Run("WRK-043 a reconnect storm leaves reservations equal to live streams", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"proj-1": 3})
		s := &workerService{connectionLimit: limit}

		var live []func()
		for i := range 100 {
			connection, err := s.reserveWorkerConnection(ctx, projectKey("proj-1"))
			if err != nil {
				continue
			}
			if i%2 == 0 {
				connection.release()
				continue
			}
			live = append(live, connection.release)
		}

		assert.Equal(t, len(live), limit.liveCount("proj-1"))
		assert.LessOrEqual(t, limit.liveCount("proj-1"), 3)
		for _, release := range live {
			release()
		}
		assert.Zero(t, limit.liveCount("proj-1"))
	})

	t.Run("WRK-044 each project counts only its own streams", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"proj-a": 1, "proj-b": 1})
		s := &workerService{connectionLimit: limit}

		_, errA := s.reserveWorkerConnection(ctx, projectKey("proj-a"))
		_, errB := s.reserveWorkerConnection(ctx, projectKey("proj-b"))
		_, errA2 := s.reserveWorkerConnection(ctx, projectKey("proj-a"))

		require.NoError(t, errA)
		require.NoError(t, errB, "a full project does not consume another project's slot")
		require.Error(t, errA2)
	})

	t.Run("WRK-044 an empty project id is passed to the limit, which decides", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"": 0})
		s := &workerService{connectionLimit: limit}

		_, err := s.reserveWorkerConnection(ctx, projectKey(""))

		require.Error(t, err)
		assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	})

	t.Run("a reservation that returns a nil release is made safe", func(t *testing.T) {
		t.Parallel()

		s := &workerService{connectionLimit: nilReleaseLimit{}}

		connection, err := s.reserveWorkerConnection(ctx, projectKey("proj-1"))

		require.NoError(t, err)
		require.NotNil(t, connection.release)
		assert.NotPanics(t, connection.release)
	})
}

func projectKey(projectID string) *domain.APIKey {
	return &domain.APIKey{ID: "key-1", ProjectID: projectID}
}

type nilReleaseLimit struct{}

func (nilReleaseLimit) ReserveConnection(context.Context, domain.WorkerConnectionRef, time.Duration) (domain.WorkerConnection, error) {
	return domain.WorkerConnection{}, nil
}

func (nilReleaseLimit) RenewConnections(_ context.Context, refs []domain.WorkerConnectionRef, _ time.Duration) []error {
	return make([]error, len(refs))
}
