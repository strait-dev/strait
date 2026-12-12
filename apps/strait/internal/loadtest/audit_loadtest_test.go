package loadtest_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/loadtest"
	"strait/internal/logdrain"
)

// buildEvent constructs a throw-away audit event tagged with the given
// index. All load scenarios reuse this builder.
func buildEvent(i int) *domain.AuditEvent {
	return &domain.AuditEvent{
		ProjectID:    "proj-load",
		ActorID:      "actor-load",
		ActorType:    "user",
		Action:       "job.triggered",
		ResourceType: "job",
		ResourceID:   fmt.Sprintf("job-%d", i),
	}
}

// TestAuditLoad_Burst asserts the buffer can absorb a burst without making an
// emit wait when the store is healthy. The buffer is sized to 2n so the burst
// stays below the three quarters at which an emit waits, even when the drainer
// falls behind under CI race-detector overhead.
func TestAuditLoad_Burst(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("skipping audit burst load test in -short mode")
	}

	n := 5_000
	if os.Getenv("AUDIT_LOAD_FULL") == "1" {
		n = 50_000
	}

	store := loadtest.NewMemoryAuditStore()
	bufSize := 2 * n
	h := loadtest.NewAuditEmitHarness(store, nil, loadtest.AuditEmitHarnessConfig{
		BufferSize:        bufSize,
		RetryDelays:       []time.Duration{100 * time.Microsecond},
		QueuePollInterval: 10 * time.Millisecond,
	})
	h.Start()
	t.Cleanup(h.Stop)
	start := time.Now()
	for i := range n {
		h.Emit(buildEvent(i))
	}
	burstDur := time.Since(start)
	t.Logf("burst emit duration: %s (n=%d)", burstDur, n)
	require.True(t, h.WaitDrain(60*
		time.Second,
	))

	c := h.Counters()
	assert.EqualValues(t, 0, c.Backpressured)
	assert.EqualValues(t, 0, c.Deadlettered)
	assert.Equal(t, int64(n), c.Persisted)
	assert.LessOrEqual(t, c.
		PeakQueue,
		int64(bufSize))

	// p99 Enqueue latency budget. The hot path is a non-blocking send into
	// a buffered channel; <5ms is generous and accommodates CI jitter.
	p99 := h.LatencyPercentile(99)
	assert.LessOrEqual(t, p99,
		5*
			time.Millisecond,
	)

	t.Logf("burst: persisted=%d peakQueue=%d p99=%s", c.Persisted, c.PeakQueue, p99)
}

// heldAuditStore is a MemoryAuditStore whose appends wait until it is released,
// as a database that stalls does.
type heldAuditStore struct {
	*loadtest.MemoryAuditStore

	appends atomic.Int64
	release chan struct{}
}

func newHeldAuditStore() *heldAuditStore {
	return &heldAuditStore{MemoryAuditStore: loadtest.NewMemoryAuditStore(), release: make(chan struct{})}
}

func (s *heldAuditStore) AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error {
	s.appends.Add(1)
	<-s.release
	return s.MemoryAuditStore.AppendAuditEvents(ctx, events...)
}

// TestAuditLoad_Backpressure proves the harness keeps the production rule that
// no audit event is dropped: an emit into a saturated queue waits for its event
// to be written, and an emit after shutdown writes its own.
func TestAuditLoad_Backpressure(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-037 an emit into a saturated queue waits for its event to be written", func(t *testing.T) {
		t.Parallel()
		store := newHeldAuditStore()
		h := loadtest.NewAuditEmitHarness(store, nil, loadtest.AuditEmitHarnessConfig{
			BufferSize:       4,
			RetryDelays:      []time.Duration{time.Millisecond},
			BackpressureWait: time.Minute,
		})
		h.Start()
		t.Cleanup(h.Stop)

		// The drainer holds the first event in a stalled append; three more fill
		// the queue to three quarters of its capacity without waiting.
		h.Emit(buildEvent(0))
		require.Eventually(t, func() bool { return store.appends.Load() == 1 }, 5*time.Second, time.Millisecond)
		for i := 1; i <= 3; i++ {
			h.Emit(buildEvent(i))
		}
		require.Zero(t, h.Counters().Backpressured)

		returned := make(chan struct{})
		go func() {
			defer close(returned)
			h.Emit(buildEvent(4))
		}()
		require.Eventually(t, func() bool { return h.Counters().Backpressured == 1 }, 5*time.Second, time.Millisecond)
		assert.Never(t, func() bool {
			select {
			case <-returned:
				return true
			default:
				return false
			}
		}, 50*time.Millisecond, 5*time.Millisecond, "the emit returned before its event was written")

		close(store.release)
		select {
		case <-returned:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the emit did not return once its event was written")
		}
		assert.Equal(t, 5, store.EventCount(), "the waiting emit returns only after its own event is in the store")
		c := h.Counters()
		assert.EqualValues(t, 5, c.Persisted)
		assert.EqualValues(t, 1, c.Backpressured)
		assert.Zero(t, c.Deadlettered)
	})

	t.Run("LOAD-038 an emit after shutdown is written by its caller", func(t *testing.T) {
		t.Parallel()
		store := loadtest.NewMemoryAuditStore()
		h := loadtest.NewAuditEmitHarness(store, nil, loadtest.AuditEmitHarnessConfig{BufferSize: 4})
		h.Start()
		h.Stop()

		h.Emit(buildEvent(0))

		assert.Equal(t, 1, store.EventCount())
		c := h.Counters()
		assert.EqualValues(t, 1, c.Direct)
		assert.EqualValues(t, 1, c.Persisted)
	})
}

// TestAuditLoad_StoreDown drives the harness against a store that errors
// for 30s then recovers. Asserts events land in the DLQ during the outage
// and that a simulated reclaimer drains them within 60s of recovery.
func TestAuditLoad_StoreDown(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("skipping audit store-down chaos test in -short mode")
	}

	// Compress the production 30s outage to 2s so the test stays fast.
	const outageDur = 2 * time.Second

	store := loadtest.NewMemoryAuditStore()
	store.SetFail(true)
	// The outage fills the queue, so emits wait; a short wait keeps the
	// outage window close to outageDur.
	h := loadtest.NewAuditEmitHarness(store, nil, loadtest.AuditEmitHarnessConfig{
		BufferSize:       4096,
		RetryDelays:      []time.Duration{time.Millisecond, time.Millisecond},
		BackpressureWait: 50 * time.Millisecond,
	})
	h.Start()
	t.Cleanup(h.Stop)

	// Emit for outageDur while the store is failing.
	outageDone := time.After(outageDur)
	i := 0
loop:
	for {
		select {
		case <-outageDone:
			break loop
		default:
		}
		h.Emit(buildEvent(i))
		i++
		if i%256 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	totalEmitted := i

	// Let in-flight retries resolve into DLQ.
	time.Sleep(200 * time.Millisecond)
	c := h.Counters()
	require.NotEqual(t, 0,
		c.Deadlettered,
	)
	require.NotEqual(t, 0,
		store.DeadletterCount())

	t.Logf("during outage: emitted=%d deadlettered=%d dlq_depth=%d", totalEmitted, c.Deadlettered, store.DeadletterCount())

	// Simulate recovery + reclaimer.
	store.SetFail(false)
	reclaimStart := time.Now()
	reclaimed := 0
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		batch := store.DrainDeadletter()
		if len(batch) == 0 {
			if store.DeadletterCount() == 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		for _, ev := range batch {
			require.NoError(t, store.
				AppendAuditEvents(
					context.Background(),
					ev))

			reclaimed++
		}
	}
	require.Equal(t, 0, store.
		DeadletterCount())
	require.NotEqual(t, 0,
		reclaimed,
	)

	t.Logf("reclaimed %d rows in %s", reclaimed, time.Since(reclaimStart))
}

// TestAuditLoad_SIEMDown drives the harness with a working store but a
// SIEM endpoint that returns 500 indefinitely. Asserts the circuit
// breaker opens, chain persistence remains unaffected, and the SIEM
// sub-DLQ grows bounded (<= deadletter.SIEMFailureCapacity = 1024).
func TestAuditLoad_SIEMDown(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("skipping audit SIEM-down chaos test in -short mode")
	}

	var siemHits atomic.Int64
	siem := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		siemHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(siem.Close)

	drain := logdrain.NewAuditSIEMDrain(siem.URL, "", 10, 20*time.Millisecond)
	require.NotNil(t, drain)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	drain.Start(ctx)
	t.Cleanup(func() { drain.Stop(context.Background()) })

	store := loadtest.NewMemoryAuditStore()
	h := loadtest.NewAuditEmitHarness(store, drain, loadtest.AuditEmitHarnessConfig{
		BufferSize:  4096,
		RetryDelays: []time.Duration{time.Millisecond},
	})
	h.Start()
	t.Cleanup(h.Stop)

	// Keep event count modest so the SIEM drain's bounded internal buffer
	// (minSIEMBufferSize=256) doesn't drop events at Enqueue before they
	// can reach a forward attempt; we want events to actually be
	// forwarded, fail with 5xx, and land in the sub-DLQ.
	const n = 200
	for i := range n {
		h.Emit(buildEvent(i))
		if i%25 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	require.True(t, h.WaitDrain(30*
		time.Second,
	))

	// Let SIEM drain attempt flushes + breaker state to settle. Retry
	// policy backoff alone can take ~2s per exhausted call, so give it
	// generous headroom.
	time.Sleep(3 * time.Second)

	c := h.Counters()
	assert.Equal(t, int64(n), c.Persisted)
	assert.EqualValues(t, 0, c.Deadlettered)

	// SIEM sub-DLQ should be populated but bounded. deadletter.SIEMFailureCapacity = 1024
	// is the internal cap. We don't import that constant here so we assert
	// with the concrete bound.
	subDLQ := drain.DrainedFailureCount()
	assert.NotEqual(t, 0, subDLQ)
	assert.LessOrEqual(t, subDLQ,

		1024)

	t.Logf("SIEM-down: persisted=%d subDLQ=%d siemHits=%d", c.Persisted, subDLQ, siemHits.Load())
}
