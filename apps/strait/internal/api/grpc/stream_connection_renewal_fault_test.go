package grpc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"strait/internal/config"
	"strait/internal/redisadapter"
	"strait/internal/testutil/netfault"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slotLimit renews like a store that answers only while up says so.
type slotLimit struct {
	up    func() bool
	hang  bool
	calls atomic.Int64
}

func (*slotLimit) ReserveConnection(context.Context, string, string, time.Duration) (func(), error) {
	return func() {}, nil
}

func (l *slotLimit) RenewConnection(ctx context.Context, _, _ string, _ time.Duration) error {
	l.calls.Add(1)
	if l.up() {
		return nil
	}
	if l.hang {
		<-ctx.Done()
		return ctx.Err()
	}
	return errors.New("store is away")
}

// renewing starts the renewal of one stream whose lease is three times
// heartbeatTimeout, and returns where the stream's end is reported. stop ends
// the stream and waits for the renewal to return.
func renewing(t *testing.T, limit ConnectionLimit, heartbeatTimeout time.Duration) (ended <-chan error, stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	service := &workerService{cfg: &config.Config{WorkerHeartbeatTimeout: heartbeatTimeout}}
	streamErr := make(chan error, 2)
	var wg conc.WaitGroup
	service.startWorkerConnectionReservationRenewal(ctx, &wg, streamErr, limit, "proj-1", "reservation-1", "worker-1")
	return streamErr, func() { cancel(); wg.Wait() }
}

func assertOpen(t *testing.T, ended <-chan error, msg string) {
	t.Helper()
	select {
	case err := <-ended:
		assert.Failf(t, "stream closed", "%s: %v", msg, err)
	default:
	}
}

func TestWRK165_AFailedRenewalDoesNotCloseAStreamWhoseLeaseRuns(t *testing.T) {
	t.Parallel()
	const timeout = 10 * time.Second // lease 30s, renewed every 10s

	t.Run("WRK-165 an outage shorter than the lease keeps the stream", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			limit := &slotLimit{up: func() bool { since := time.Since(start); return since < 5*time.Second || since > 25*time.Second }}
			ended, stop := renewing(t, limit, timeout)
			defer stop()

			time.Sleep(2 * time.Minute)
			synctest.Wait()
			assertOpen(t, ended, "WRK-165")
			assert.GreaterOrEqual(t, limit.calls.Load(), int64(11), "renewals go on")
		})
	})

	t.Run("WRK-165 an outage that lasts closes it when the lease ends, not before", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			// The last renewal to succeed is the one at 10s: the lease ends at 40s.
			limit := &slotLimit{up: func() bool { return time.Since(start) < 15*time.Second }}
			ended, stop := renewing(t, limit, timeout)
			defer stop()

			time.Sleep(40*time.Second - time.Millisecond)
			synctest.Wait()
			assertOpen(t, ended, "WRK-165 before the lease ends")

			time.Sleep(2 * time.Millisecond)
			synctest.Wait()
			select {
			case err := <-ended:
				require.ErrorIs(t, err, errWorkerConnectionRenewalFailed)
			default:
				assert.Fail(t, "WRK-165: the stream outlived its lease")
			}
		})
	})

	t.Run("WRK-165 a renewal that never answers does not hold the stream open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limit := &slotLimit{up: func() bool { return false }, hang: true}
			ended, stop := renewing(t, limit, timeout)
			defer stop()

			time.Sleep(41 * time.Second) // the lease, plus the one call in flight at its end
			synctest.Wait()
			select {
			case err := <-ended:
				require.ErrorIs(t, err, errWorkerConnectionRenewalFailed)
			default:
				assert.Fail(t, "WRK-165: a hung renewal kept the stream")
			}
		})
	})
}

// redisSlotLimit renews a slot in Redis the way the connection limiter does:
// one command, for the connection limit use of the shared client.
type redisSlotLimit struct {
	client  *redis.Client
	renewed atomic.Int64
}

func (*redisSlotLimit) ReserveConnection(context.Context, string, string, time.Duration) (func(), error) {
	return func() {}, nil
}

func (l *redisSlotLimit) RenewConnection(ctx context.Context, projectID, reservationID string, lease time.Duration) error {
	err := l.client.Set(redisadapter.With(ctx, redisadapter.ConnectionLimit), "slot:"+projectID+":"+reservationID, 1, lease).Err()
	if err == nil {
		l.renewed.Add(1)
	}
	return err
}

func TestWRK165_AWorkerStreamOutlivesARedisBlip(t *testing.T) {
	t.Parallel()
	const timeout = time.Second // lease 3s, renewed every second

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
		ended, stop := renewing(t, limit, timeout)
		defer stop()

		proxy.Blackhole()
		select {
		case err := <-ended:
			require.Failf(t, "stream closed", "WRK-165 during the blip: %v", err)
		case <-time.After(1500 * time.Millisecond):
		}
		proxy.Heal()

		require.Eventually(t, func() bool { return limit.renewed.Load() >= 3 }, 10*time.Second, 50*time.Millisecond,
			"WRK-165: renewals resume")
		assertOpen(t, ended, "WRK-165 after the blip")
	})

	t.Run("WRK-165 a Redis that stays away ends the stream with its lease", func(t *testing.T) {
		t.Parallel()
		limit, proxy := proxied(t)
		start := time.Now()
		ended, stop := renewing(t, limit, timeout)
		defer stop()
		proxy.Blackhole()

		select {
		case err := <-ended:
			require.ErrorIs(t, err, errWorkerConnectionRenewalFailed)
			assert.GreaterOrEqual(t, time.Since(start), 3*time.Second, "WRK-165: closed before the lease ended")
		case <-time.After(10 * time.Second):
			require.Fail(t, "WRK-165: the stream outlived its lease")
		}
	})
}
