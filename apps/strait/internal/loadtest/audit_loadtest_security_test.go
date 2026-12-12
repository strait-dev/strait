package loadtest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

type blockingAuditStore struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingAuditStore() *blockingAuditStore {
	return &blockingAuditStore{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (s *blockingAuditStore) AppendAuditEvents(context.Context, ...*domain.AuditEvent) error {
	s.once.Do(func() { close(s.started) })
	<-s.release
	return nil
}

func (s *blockingAuditStore) CreateAuditEventDeadletter(context.Context, *domain.AuditEvent, string, int) error {
	return nil
}

func testAuditEvent(i int) *domain.AuditEvent {
	return &domain.AuditEvent{
		ProjectID:    "proj-load",
		ActorID:      "actor-load",
		ActorType:    "user",
		Action:       "job.triggered",
		ResourceType: "job",
		ResourceID:   fmt.Sprintf("job-%d", i),
	}
}

func TestAuditEmitHarness_WaitDrainWaitsForInFlightEvent(t *testing.T) {
	t.Parallel()

	// Room for the event below three quarters of the queue, so the emit hands it
	// over without waiting for the stalled write.
	store := newBlockingAuditStore()
	h := NewAuditEmitHarness(store, nil, AuditEmitHarnessConfig{BufferSize: 4})
	h.Start()
	t.Cleanup(h.Stop)

	h.Emit(testAuditEvent(1))
	select {
	case <-store.started:
	case <-time.After(time.Second):
		require.Fail(t, "drainer did not start processing event")
	}
	require.False(t, h.
		WaitDrain(20*
			time.Millisecond,
		))

	close(store.release)
	require.True(t, h.
		WaitDrain(time.
			Second))
}

func TestAuditEmitHarness_LatencyPercentileBoundaries(t *testing.T) {
	t.Parallel()

	h := NewAuditEmitHarness(NewMemoryAuditStore(), nil, AuditEmitHarnessConfig{
		LatencySamples: 3,
	})

	require.Zero(t, h.LatencyPercentile(50))
	require.Zero(t, h.LatencyPercentile(0))
	require.Zero(t, h.LatencyPercentile(101))

	h.recordLatency(time.Millisecond)
	h.recordLatency(2 * time.Millisecond)
	h.recordLatency(3 * time.Millisecond)

	require.Equal(t, 2*time.Millisecond, h.LatencyPercentile(50))
	require.Equal(t, 3*time.Millisecond, h.LatencyPercentile(100))
}

func TestAuditEmitHarness_ConcurrentEmitAndStopDoesNotPanic(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()

	store := NewMemoryAuditStore()
	h := NewAuditEmitHarness(store, nil, AuditEmitHarnessConfig{BufferSize: 8})
	h.Start()

	panicCh := make(chan any, 32)
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		{
			i := i
			concWG.Go(func() {
				defer wg.Done()
				defer func() {
					if r := recover(); r != nil {
						panicCh <- r
					}
				}()
				h.Emit(testAuditEvent(i))
			})
		}
	}
	h.Stop()
	wg.Wait()
	close(panicCh)

	if panicValue, ok := <-panicCh; ok {
		require.Failf(t, "Emit panicked during concurrent Stop", "%v", panicValue)
	}
}
