//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package workers

import (
	"context"
	"errors"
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
	mu     sync.Mutex
	caps   map[string]int
	live   map[string]map[string]struct{}
	denied atomic.Int32
}

func newCappedConnectionLimit(caps map[string]int) *cappedConnectionLimit {
	return &cappedConnectionLimit{caps: caps, live: map[string]map[string]struct{}{}}
}

func (c *cappedConnectionLimit) ReserveConnection(_ context.Context, projectID, reservationID string, _ time.Duration) (func(), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	limit, ok := c.caps[projectID]
	if !ok {
		limit = -1
	}
	if c.live[projectID] == nil {
		c.live[projectID] = map[string]struct{}{}
	}
	if limit >= 0 && len(c.live[projectID]) >= limit {
		c.denied.Add(1)
		return nil, errors.New("worker connection limit reached")
	}
	c.live[projectID][reservationID] = struct{}{}
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.live[projectID], reservationID)
	}, nil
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

		id, release, err := s.reserveWorkerConnection(ctx, "proj-1")

		require.NoError(t, err)
		assert.Empty(t, id)
		require.NotNil(t, release)
		assert.NotPanics(t, release)
	})

	t.Run("WRK-041 below the project limit a worker connects with a reservation", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"proj-1": 2})
		s := &workerService{connectionLimit: limit}

		id, release, err := s.reserveWorkerConnection(ctx, "proj-1")

		require.NoError(t, err)
		assert.NotEmpty(t, id)
		assert.Equal(t, 1, limit.liveCount("proj-1"))
		release()
		assert.Zero(t, limit.liveCount("proj-1"))
	})

	t.Run("WRK-041 at the project limit the next worker is refused with resource exhausted", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"proj-1": 1})
		s := &workerService{connectionLimit: limit}
		_, _, err := s.reserveWorkerConnection(ctx, "proj-1")
		require.NoError(t, err)

		id, release, err := s.reserveWorkerConnection(ctx, "proj-1")

		require.Error(t, err)
		assert.Equal(t, codes.ResourceExhausted, status.Code(err))
		assert.Empty(t, id)
		assert.NotPanics(t, release, "a refused reservation still returns a safe release")
		assert.Equal(t, 1, limit.liveCount("proj-1"))
	})

	t.Run("WRK-041 a project with no limit never blocks", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"proj-capped": 1})
		s := &workerService{connectionLimit: limit}

		for range 50 {
			_, _, err := s.reserveWorkerConnection(ctx, "proj-open")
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
				if _, _, err := s.reserveWorkerConnection(ctx, "proj-1"); err != nil {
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
			_, release, err := s.reserveWorkerConnection(ctx, "proj-1")
			if err != nil {
				continue
			}
			if i%2 == 0 {
				release()
				continue
			}
			live = append(live, release)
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

		_, _, errA := s.reserveWorkerConnection(ctx, "proj-a")
		_, _, errB := s.reserveWorkerConnection(ctx, "proj-b")
		_, _, errA2 := s.reserveWorkerConnection(ctx, "proj-a")

		require.NoError(t, errA)
		require.NoError(t, errB, "a full project does not consume another project's slot")
		require.Error(t, errA2)
	})

	t.Run("WRK-044 an empty project id is passed to the limit, which decides", func(t *testing.T) {
		t.Parallel()

		limit := newCappedConnectionLimit(map[string]int{"": 0})
		s := &workerService{connectionLimit: limit}

		_, _, err := s.reserveWorkerConnection(ctx, "")

		require.Error(t, err)
		assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	})

	t.Run("a reservation that returns a nil release is made safe", func(t *testing.T) {
		t.Parallel()

		s := &workerService{connectionLimit: nilReleaseLimit{}}

		_, release, err := s.reserveWorkerConnection(ctx, "proj-1")

		require.NoError(t, err)
		require.NotNil(t, release)
		assert.NotPanics(t, release)
	})
}

type nilReleaseLimit struct{}

func (nilReleaseLimit) ReserveConnection(context.Context, string, string, time.Duration) (func(), error) {
	return nil, nil
}

func (nilReleaseLimit) RenewConnections(_ context.Context, refs []domain.WorkerConnectionRef, _ time.Duration) []error {
	return make([]error, len(refs))
}
