package workers

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/redisadapter"
	"strait/internal/testutil/netfault"
)

// slotLimit renews like a store that answers only while up says so.
type slotLimit struct {
	up    func() bool
	hang  bool
	calls atomic.Int64
}

func (*slotLimit) ReserveConnection(context.Context, domain.WorkerConnectionRef, time.Duration) (domain.WorkerConnection, error) {
	return domain.WorkerConnection{Release: func() {}}, nil
}

func (l *slotLimit) RenewConnections(ctx context.Context, refs []domain.WorkerConnectionRef, _ time.Duration) []error {
	l.calls.Add(1)
	errs := make([]error, len(refs))
	if l.up() {
		return errs
	}
	err := errors.New("store is away")
	if l.hang {
		<-ctx.Done()
		err = ctx.Err()
	}
	for i := range errs {
		errs[i] = err
	}
	return errs
}

// renewing runs the liveness loop of a node holding one stream, and returns what
// closes when the stream is told to end. stop ends the loop and waits for it.
func renewing(t *testing.T, limit ConnectionLimit, lease time.Duration) (ended func() <-chan struct{}, reason func() error, stop func()) {
	t.Helper()
	registry := NewConnectionRegistry()
	worker := livenessWorker("worker-1", "reservation-1", time.Now())
	require.NoError(t, registry.Register(worker))
	liveness := newWorkerLiveness(registry, &recordingLivenessStore{}, limit, lease, time.Hour)

	ctx, cancel := context.WithCancel(t.Context())
	var wg conc.WaitGroup
	wg.Go(func() { liveness.run(ctx) })
	return func() <-chan struct{} { return worker.abortCh },
		worker.abortReason,
		func() { cancel(); wg.Wait() }
}

func assertOpen(t *testing.T, ended <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ended:
		assert.Failf(t, "stream closed", "%s", msg)
	default:
	}
}

func TestWRK165_AFailedRenewalDoesNotCloseAStreamWhoseLeaseRuns(t *testing.T) {
	t.Parallel()
	const lease = 30 * time.Second // renewed from 10s on

	t.Run("WRK-165 an outage shorter than the lease keeps the stream", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			limit := &slotLimit{up: func() bool { since := time.Since(start); return since < 5*time.Second || since > 25*time.Second }}
			ended, _, stop := renewing(t, limit, lease)
			defer stop()

			time.Sleep(2 * time.Minute)
			synctest.Wait()
			assertOpen(t, ended(), "WRK-165")
			assert.GreaterOrEqual(t, limit.calls.Load(), int64(11), "renewals go on")
		})
	})

	t.Run("WRK-165 an outage that lasts closes it when the lease ends, not before", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			// The last renewal to succeed is the one at 10s: the lease ends at 40s.
			limit := &slotLimit{up: func() bool { return time.Since(start) < 15*time.Second }}
			ended, reason, stop := renewing(t, limit, lease)
			defer stop()

			time.Sleep(40*time.Second - time.Millisecond)
			synctest.Wait()
			assertOpen(t, ended(), "WRK-165 before the lease ends")

			time.Sleep(2 * time.Millisecond)
			synctest.Wait()
			select {
			case <-ended():
				require.ErrorIs(t, reason(), errWorkerConnectionRenewalFailed)
			default:
				assert.Fail(t, "WRK-165: the stream outlived its lease")
			}
		})
	})

	// A lease that is no whole number of flush intervals ends between two of
	// them.
	t.Run("WRK-165 a lease that ends between two flushes closes the stream then", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			limit := &slotLimit{up: func() bool { return false }}
			ended, _, stop := renewing(t, limit, 31*time.Second)
			defer stop()

			time.Sleep(31*time.Second - time.Millisecond)
			synctest.Wait()
			assertOpen(t, ended(), "WRK-165 before the lease ends")

			time.Sleep(2 * time.Millisecond)
			synctest.Wait()
			select {
			case <-ended():
			default:
				assert.Fail(t, "WRK-165: the stream outlived its lease")
			}
		})
	})

	t.Run("WRK-165 a renewal that never answers does not hold the stream open", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			limit := &slotLimit{up: func() bool { return false }, hang: true}
			ended, reason, stop := renewing(t, limit, lease)
			defer stop()

			time.Sleep(35 * time.Second) // the lease, plus the one call in flight at its end
			synctest.Wait()
			select {
			case <-ended():
				require.ErrorIs(t, reason(), errWorkerConnectionRenewalFailed)
			default:
				assert.Fail(t, "WRK-165: a hung renewal kept the stream")
			}
		})
	})
}

// redisSlotLimit renews a slot in Redis the way the connection limiter does:
// one command per slot, for the connection limit use of the shared client.
type redisSlotLimit struct {
	client  *redis.Client
	renewed atomic.Int64
}

func (*redisSlotLimit) ReserveConnection(context.Context, domain.WorkerConnectionRef, time.Duration) (domain.WorkerConnection, error) {
	return domain.WorkerConnection{Release: func() {}}, nil
}

func (l *redisSlotLimit) RenewConnections(ctx context.Context, refs []domain.WorkerConnectionRef, lease time.Duration) []error {
	errs := make([]error, len(refs))
	for i, ref := range refs {
		key := "slot:" + ref.ProjectID + ":" + ref.ReservationID
		errs[i] = l.client.Set(redisadapter.With(ctx, redisadapter.ConnectionLimit), key, 1, lease).Err()
		if errs[i] == nil {
			l.renewed.Add(1)
		}
	}
	return errs
}

func TestWRK165_AWorkerStreamOutlivesARedisBlip(t *testing.T) {
	t.Parallel()
	const lease = 3 * time.Second // renewed from every second on

	proxied := func(t *testing.T) (*redisSlotLimit, *netfault.Proxy) {
		t.Helper()
		proxy, err := netfault.New(miniredis.RunT(t).Addr())
		require.NoError(t, err)
		t.Cleanup(proxy.Close)
		client := redis.NewClient(&redis.Options{Addr: proxy.Addr(), ContextTimeoutEnabled: true})
		t.Cleanup(func() { _ = client.Close() })
		client.AddHook(redisadapter.New(redisadapter.Config{}))
		return &redisSlotLimit{client: client}, proxy
	}

	t.Run("WRK-165 a blackholed Redis that comes back leaves the stream open", func(t *testing.T) {
		t.Parallel()
		limit, proxy := proxied(t)
		ended, _, stop := renewing(t, limit, lease)
		defer stop()

		proxy.Blackhole()
		select {
		case <-ended():
			require.Fail(t, "WRK-165: stream closed during the blip")
		case <-time.After(1500 * time.Millisecond):
		}
		proxy.Heal()

		require.Eventually(t, func() bool { return limit.renewed.Load() >= 3 }, 10*time.Second, 50*time.Millisecond,
			"WRK-165: renewals resume")
		assertOpen(t, ended(), "WRK-165 after the blip")
	})

	t.Run("WRK-165 a Redis that stays away ends the stream with its lease", func(t *testing.T) {
		t.Parallel()
		limit, proxy := proxied(t)
		start := time.Now()
		ended, reason, stop := renewing(t, limit, lease)
		defer stop()
		proxy.Blackhole()

		select {
		case <-ended():
			require.ErrorIs(t, reason(), errWorkerConnectionRenewalFailed)
			assert.GreaterOrEqual(t, time.Since(start), lease, "WRK-165: closed before the lease ended")
		case <-time.After(10 * time.Second):
			require.Fail(t, "WRK-165: the stream outlived its lease")
		}
	})
}
