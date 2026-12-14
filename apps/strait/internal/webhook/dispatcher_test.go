package webhook

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// claimStore is an in-memory delivery table with the claim and the batched,
// claim-checked outcome write of the real store.
type claimStore struct {
	mu      sync.Mutex
	order   []string
	rows    map[string]domain.WebhookDelivery
	claimed map[string]bool
	claims  []domain.WebhookClaim
	batches [][]string
	// beforeWrite, when set, runs before each outcome write.
	beforeWrite func(ids []string) error
}

func newClaimStore() *claimStore {
	return &claimStore{rows: map[string]domain.WebhookDelivery{}, claimed: map[string]bool{}}
}

func (s *claimStore) GetWebhookSubscriptionSecrets(context.Context, string) (secret, previous string, expiresAt *time.Time, err error) {
	return "signing-secret", "", nil, nil
}

func (s *claimStore) UpdateWebhookDelivery(context.Context, *domain.WebhookDelivery) error {
	return nil
}

func (s *claimStore) UpdateEventTriggerNotifyStatus(context.Context, string, string) error {
	return nil
}

func (s *claimStore) ClaimDueWebhookDeliveries(_ context.Context, claim domain.WebhookClaim) ([]domain.WebhookDelivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims = append(s.claims, claim)
	var due []domain.WebhookDelivery
	for _, id := range s.order {
		row := s.rows[id]
		if row.Status == domain.WebhookStatusPending && row.NextRetryAt != nil && !row.NextRetryAt.After(time.Now()) {
			row.ClaimToken = "token-" + id
			due = append(due, row)
		}
	}
	return claimRows(due, claim, s.claimed), nil
}

func (s *claimStore) UpdateClaimedWebhookDeliveries(_ context.Context, deliveries []*domain.WebhookDelivery) ([]string, error) {
	ids := make([]string, len(deliveries))
	for i, d := range deliveries {
		ids[i] = d.ID
	}
	if s.beforeWrite != nil {
		if err := s.beforeWrite(ids); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batches = append(s.batches, ids)
	written := make([]string, 0, len(deliveries))
	for _, d := range deliveries {
		if !s.claimed[d.ID] {
			continue
		}
		delete(s.claimed, d.ID)
		row := *d
		row.ClaimToken = ""
		s.rows[d.ID] = row
		written = append(written, d.ID)
	}
	return written, nil
}

func (s *claimStore) add(id, url string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	due := time.Now().Add(-time.Second)
	s.order = append(s.order, id)
	s.rows[id] = domain.WebhookDelivery{
		ID: id, WebhookURL: url, ProjectID: "p1", Status: domain.WebhookStatusPending,
		MaxAttempts: 5, NextRetryAt: &due, Payload: []byte(`{}`),
	}
}

func (s *claimStore) row(id string) domain.WebhookDelivery {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rows[id]
}

func (s *claimStore) count(status string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id := range s.rows {
		if s.rows[id].Status == status {
			n++
		}
	}
	return n
}

func (s *claimStore) claimCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.claims)
}

// endpoint is a test server that tracks how many requests are open at once. A
// hanging endpoint holds each request until release.
type endpoint struct {
	*httptest.Server

	open, peak, served atomic.Int32
	gate               chan struct{}
	releaseOnce        sync.Once
}

func newEndpoint(t *testing.T, hang bool, delay time.Duration) *endpoint {
	t.Helper()
	e := &endpoint{gate: make(chan struct{})}
	if !hang {
		close(e.gate)
		e.releaseOnce.Do(func() {})
	}
	e.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		open := e.open.Add(1)
		defer e.open.Add(-1)
		for {
			peak := e.peak.Load()
			if open <= peak || e.peak.CompareAndSwap(peak, open) {
				break
			}
		}
		select {
		case <-e.gate:
		case <-r.Context().Done():
			return
		}
		time.Sleep(delay)
		e.served.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(func() {
		e.release()
		e.Close()
	})
	return e
}

func (e *endpoint) release() {
	e.releaseOnce.Do(func() { close(e.gate) })
}

// runWorker starts a worker whose poll is too slow to matter and stops it with
// the test.
func runWorker(t *testing.T, store DeliveryStore, opts ...DeliveryWorkerOption) (*DeliveryWorker, context.CancelFunc) {
	t.Helper()
	worker := NewDeliveryWorker(store, slog.New(slog.DiscardHandler),
		append([]DeliveryWorkerOption{WithAllowPrivateEndpoints(true)}, opts...)...)
	ctx, cancel := context.WithCancel(context.Background())
	var wg conc.WaitGroup
	wg.Go(func() {
		assert.NoError(t, worker.RunWorker(ctx, time.Hour), "a worker that was told to stop did not fail")
	})
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	return worker, cancel
}

func TestEVT135_BacklogDrainsWithoutWaitingForThePoll(t *testing.T) {
	t.Parallel()
	server := newEndpoint(t, false, 0)
	store := newClaimStore()
	for i := range 300 {
		store.add(fmt.Sprintf("d%d", i), server.URL)
	}

	runWorker(t, store, WithConcurrency(20), WithHostConcurrency(20))

	require.Eventually(t, func() bool { return store.count(domain.WebhookStatusDelivered) == 300 },
		10*time.Second, 5*time.Millisecond)
	assert.LessOrEqual(t, server.peak.Load(), int32(20))
}

func TestEVT135_WakeSendsANewDeliveryAtOnce(t *testing.T) {
	t.Parallel()
	server := newEndpoint(t, false, 0)
	store := newClaimStore()
	worker, _ := runWorker(t, store)
	require.Eventually(t, func() bool { return store.claimCount() == 1 }, time.Second, time.Millisecond)

	store.add("d1", server.URL)
	worker.Wake()

	assert.Eventually(t, func() bool { return server.served.Load() == 1 }, 5*time.Second, time.Millisecond)
}

func TestEVT131_SlowHostHoldsOnlyItsShare(t *testing.T) {
	t.Parallel()
	slow := newEndpoint(t, true, 0)
	fast := []*endpoint{newEndpoint(t, false, time.Millisecond), newEndpoint(t, false, time.Millisecond)}
	store := newClaimStore()
	for i := range 40 {
		store.add(fmt.Sprintf("slow%d", i), slow.URL)
	}
	for i := range 60 {
		store.add(fmt.Sprintf("fast%d", i), fast[i%2].URL)
	}

	worker, _ := runWorker(t, store, WithConcurrency(10), WithHostConcurrency(3))

	require.Eventually(t, func() bool { return fast[0].served.Load()+fast[1].served.Load() == 60 },
		4*time.Second, 5*time.Millisecond, "the fast hosts finish while the slow one hangs")
	assert.EqualValues(t, 3, slow.peak.Load())
	assert.LessOrEqual(t, fast[0].peak.Load(), int32(3))
	assert.Zero(t, slow.served.Load())

	slow.release()
	assert.Eventually(t, func() bool {
		// A request that timed out while the host hung is due again later.
		worker.Wake()
		return store.count(domain.WebhookStatusDelivered) == 100
	}, 10*time.Second, 5*time.Millisecond, "the slow host's backlog drains once it answers")
}

func TestEVT131_NodeNeverHoldsMoreThanItsConcurrency(t *testing.T) {
	t.Parallel()
	// Enough hosts that the reserved slot also has one that holds nothing.
	servers := make([]*endpoint, 6)
	for i := range servers {
		servers[i] = newEndpoint(t, true, 0)
	}
	store := newClaimStore()
	for i := range 30 {
		store.add(fmt.Sprintf("d%d", i), servers[i%len(servers)].URL)
	}

	runWorker(t, store, WithConcurrency(5), WithHostConcurrency(4))

	open := func() (n int32) {
		for _, s := range servers {
			n += s.open.Load()
		}
		return n
	}
	require.Eventually(t, func() bool { return open() == 5 }, 2*time.Second, time.Millisecond)
	assert.Never(t, func() bool { return open() > 5 }, 200*time.Millisecond, 5*time.Millisecond)
	for _, s := range servers {
		s.release()
	}
}

func TestEVT133_ShutdownWithOpenRequests(t *testing.T) {
	t.Parallel()

	start := func(t *testing.T) (*endpoint, *claimStore, *DeliveryWorker, context.CancelFunc) {
		t.Helper()
		server := newEndpoint(t, true, 0)
		store := newClaimStore()
		store.add("open", server.URL)
		worker, cancel := runWorker(t, store, WithConcurrency(1))
		require.Eventually(t, func() bool { return server.open.Load() == 1 }, 2*time.Second, time.Millisecond)
		store.add("waiting", server.URL)
		return server, store, worker, cancel
	}

	t.Run("EVT-133 the open request finishes and is recorded and nothing new is claimed", func(t *testing.T) {
		t.Parallel()
		server, store, worker, cancel := start(t)

		// The service cancels the worker's context and drains at the same time.
		cancel()
		var wg conc.WaitGroup
		var shutdownErr error
		wg.Go(func() {
			ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
			defer done()
			shutdownErr = worker.Shutdown(ctx)
		})
		assert.Never(t, func() bool { return server.open.Load() == 0 }, 100*time.Millisecond, 5*time.Millisecond,
			"canceling the context must not cut the request")
		server.release()
		wg.Wait()

		require.NoError(t, shutdownErr)
		assert.Equal(t, domain.WebhookStatusDelivered, store.row("open").Status)
		assert.Equal(t, domain.WebhookStatusPending, store.row("waiting").Status)
		assert.EqualValues(t, 1, server.served.Load())
	})

	t.Run("EVT-133 a request cut at the drain deadline is not recorded as an attempt", func(t *testing.T) {
		t.Parallel()
		_, store, worker, _ := start(t)

		ctx, done := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer done()
		err := worker.Shutdown(ctx)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		got := store.row("open")
		assert.Equal(t, domain.WebhookStatusPending, got.Status)
		assert.Zero(t, got.Attempts)
		assert.Empty(t, got.LastError)
	})
}

func TestEVT126_OpenBreakerDefersUntilItHalfOpens(t *testing.T) {
	t.Parallel()
	server := newEndpoint(t, false, 0)
	store := newClaimStore()
	store.add("d1", server.URL)
	breaker := NewRedisWebhookCircuitBreaker(nil, true,
		WithWebhookCircuitBreakerThreshold(1), WithWebhookCircuitBreakerOpenDuration(10*time.Minute))
	breaker.RecordFailure(context.Background(), breakerKey("project:p1", server.URL))
	before := time.Now()

	runWorker(t, store, WithCircuitBreaker(breaker))

	require.Eventually(t, func() bool { return store.row("d1").LastError != "" }, 2*time.Second, time.Millisecond)
	got := store.row("d1")
	assert.Zero(t, got.Attempts)
	assert.Zero(t, server.served.Load())
	require.NotNil(t, got.NextRetryAt)
	assert.True(t, got.NextRetryAt.After(before.Add(9*time.Minute)), "next attempt %v", got.NextRetryAt)
	assert.True(t, got.NextRetryAt.Before(before.Add(13*time.Minute)), "next attempt %v", got.NextRetryAt)
}

func TestEVT131_OutcomesAreWrittenInBatches(t *testing.T) {
	t.Parallel()

	claimedStore := func(t *testing.T, n int) (*claimStore, []*domain.WebhookDelivery) {
		t.Helper()
		store := newClaimStore()
		for i := range n {
			store.add(fmt.Sprintf("d%d", i), "https://example.com/hook")
		}
		claimed, err := store.ClaimDueWebhookDeliveries(context.Background(), domain.WebhookClaim{Limit: n, PerHost: n})
		require.NoError(t, err)
		require.Len(t, claimed, n)
		deliveries := make([]*domain.WebhookDelivery, n)
		for i := range claimed {
			claimed[i].Status = domain.WebhookStatusDelivered
			deliveries[i] = &claimed[i]
		}
		return store, deliveries
	}
	// writeBehind starts one write, holds it in the store, queues the others
	// behind it and then lets it go.
	writeBehind := func(t *testing.T, store *claimStore, deliveries []*domain.WebhookDelivery, fail func([]string) error) ([]bool, []error) {
		t.Helper()
		var writer outcomeWriter
		entered, gate := make(chan struct{}), make(chan struct{})
		var first sync.Once
		store.beforeWrite = func(ids []string) error {
			first.Do(func() {
				close(entered)
				<-gate
			})
			if fail != nil {
				return fail(ids)
			}
			return nil
		}
		written, errs := make([]bool, len(deliveries)), make([]error, len(deliveries))
		var wg conc.WaitGroup
		write := func(i int) {
			wg.Go(func() { written[i], errs[i] = writer.write(context.Background(), store, deliveries[i]) })
		}
		write(0)
		<-entered
		for i := 1; i < len(deliveries); i++ {
			write(i)
		}
		require.Eventually(t, func() bool {
			writer.mu.Lock()
			defer writer.mu.Unlock()
			return len(writer.pending) == len(deliveries)-1
		}, 2*time.Second, time.Millisecond)
		close(gate)
		wg.Wait()
		return written, errs
	}

	t.Run("EVT-131 outcomes that arrive during a write share the next one", func(t *testing.T) {
		t.Parallel()
		store, deliveries := claimedStore(t, 8)

		written, errs := writeBehind(t, store, deliveries, nil)

		require.Len(t, store.batches, 2)
		assert.Len(t, store.batches[0], 1)
		assert.Len(t, store.batches[1], 7)
		assert.NotContains(t, written, false)
		require.NoError(t, errors.Join(errs...))
		assert.Empty(t, deliveries[3].ClaimToken)
	})

	t.Run("EVT-132 an outcome whose claim was lost reports it", func(t *testing.T) {
		t.Parallel()
		store, deliveries := claimedStore(t, 3)
		delete(store.claimed, "d2")

		written, errs := writeBehind(t, store, deliveries, nil)

		assert.Equal(t, []bool{true, true, false}, written)
		assert.NoError(t, errs[2])
	})

	t.Run("EVT-131 a row the database refuses does not hold back the others", func(t *testing.T) {
		t.Parallel()
		store, deliveries := claimedStore(t, 4)
		refused := errors.New("refused")

		written, errs := writeBehind(t, store, deliveries, func(ids []string) error {
			if slices.Contains(ids, "d2") {
				return refused
			}
			return nil
		})

		assert.Equal(t, []bool{true, true, false, true}, written)
		require.ErrorIs(t, errs[2], refused)
		require.NoError(t, errors.Join(errs[0], errs[1], errs[3]))
	})
}

func TestDispatcher_HangingHostsCannotFillEverySlot(t *testing.T) {
	t.Parallel()
	store := newClaimStore()
	slow := []*endpoint{newEndpoint(t, true, 0), newEndpoint(t, true, 0)}
	for i, server := range slow {
		for j := range 10 {
			store.add(fmt.Sprintf("slow-%d-%d", i, j), server.URL)
		}
	}
	fast := newEndpoint(t, false, 0)
	for i := range 20 {
		store.add(fmt.Sprintf("fast-%d", i), fast.URL)
	}

	runWorker(t, store, WithConcurrency(10), WithHostConcurrency(5))

	require.Eventually(t, func() bool { return fast.served.Load() == 20 }, 4*time.Second, 5*time.Millisecond,
		"EVT-131 two hanging hosts with older backlogs leave a slot for a third")
	assert.LessOrEqual(t, slow[0].open.Load()+slow[1].open.Load(), int32(9))
	for _, server := range slow {
		server.release()
	}
}
