package usage

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/redisadapter"
	"strait/internal/testutil/netfault"
	"strait/internal/testutil/tasks"
)

// heldCarry is a Redis whose calls end when the test says so. With no limit every place is granted.
type heldCarry struct {
	mu sync.Mutex
	// calls are the ids of each call, returns with a minus sign.
	calls [][]string
	// answer ends one call, with the error it got.
	answer chan error
}

func newHeldLine() (*slotLine, *heldCarry) {
	h := &heldCarry{answer: make(chan error)}
	return newSlotLine(h.carry), h
}

func (h *heldCarry) carry(_ context.Context, slots []*slot) {
	ids := make([]string, len(slots))
	for i, s := range slots {
		ids[i] = s.id
		if s.giveBack {
			ids[i] = "-" + s.id
		}
	}
	h.mu.Lock()
	h.calls = append(h.calls, ids)
	h.mu.Unlock()
	err := <-h.answer
	request := &slotRequest{}
	for _, s := range slots {
		s.request, s.err = request, err
	}
}

func (h *heldCarry) sent() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.calls)
}

func lineSlot(projectID, id string) *slot {
	return &slot{sets: slotSets{projectID: projectID, apiKeyID: "key"}, id: id}
}

func TestSlotLine(t *testing.T) {
	t.Parallel()

	t.Run("WRK-230 streams that wait at the same moment share the next call, up to its bound", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			line, held := newHeldLine()
			streams := tasks.New(t)
			var admitted atomic.Int64
			connect := func(id string) {
				streams.Go(func() {
					if line.wait(t.Context(), lineSlot("p1", id)) == nil {
						admitted.Add(1)
					}
				})
			}
			connect("first")
			synctest.Wait()
			for i := range slotCallMax + 1 {
				connect(strconv.Itoa(i))
			}
			synctest.Wait()
			require.Len(t, held.sent(), 1, "one call at a time")
			for range 3 {
				held.answer <- nil
				synctest.Wait()
			}
			streams.Wait()

			calls := held.sent()
			require.Len(t, calls, 3)
			assert.Equal(t, []string{"first"}, calls[0], "a stream that finds no call under way goes at once")
			assert.Len(t, calls[1], slotCallMax)
			assert.Len(t, calls[2], 1)
			assert.EqualValues(t, slotCallMax+2, admitted.Load())
		})
	})

	t.Run("WRK-231 the storm of one project does not hold up a stream of another", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			line, held := newHeldLine()
			streams := tasks.New(t)
			for i := range 4 * slotCallMax {
				streams.Go(func() { assert.NoError(t, line.wait(t.Context(), lineSlot("storm", strconv.Itoa(i)))) })
			}
			synctest.Wait()
			streams.Go(func() { assert.NoError(t, line.wait(t.Context(), lineSlot("quiet", "quiet"))) })
			synctest.Wait()
			held.answer <- nil
			synctest.Wait()

			assert.Contains(t, held.sent()[1], "quiet", "it came last and is in the next call")
			close(held.answer)
			streams.Wait()
		})
	})

	t.Run("WRK-232 a stream that leaves the line is not asked for", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			line, held := newHeldLine()
			streams := tasks.New(t)
			streams.Go(func() { assert.NoError(t, line.wait(t.Context(), lineSlot("p1", "stays"))) })
			synctest.Wait()
			ctx, cancel := context.WithCancel(t.Context())
			streams.Go(func() { assert.ErrorIs(t, line.wait(ctx, lineSlot("p1", "leaves")), context.Canceled) })
			synctest.Wait()
			cancel()
			synctest.Wait()
			held.answer <- nil
			streams.Wait()

			assert.Equal(t, [][]string{{"stays"}}, held.sent())
			assert.False(t, line.running)
			assert.Empty(t, line.queues)
		})
	})

	t.Run("WRK-232 the place of a stream that left during its call is given back after the answer", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			line, held := newHeldLine()
			streams := tasks.New(t)
			streams.Go(func() { assert.NoError(t, line.wait(t.Context(), lineSlot("p1", "first"))) })
			synctest.Wait()
			streams.Go(func() { assert.NoError(t, line.wait(t.Context(), lineSlot("p1", "leads"))) })
			synctest.Wait()
			ctx, cancel := context.WithCancel(t.Context())
			streams.Go(func() { assert.ErrorIs(t, line.wait(ctx, lineSlot("p1", "leaves")), context.Canceled) })
			synctest.Wait()
			held.answer <- nil
			synctest.Wait()
			require.Equal(t, [][]string{{"first"}, {"leads", "leaves"}}, held.sent())

			cancel()
			synctest.Wait()
			require.Len(t, held.sent(), 2, "a return before the answer could overtake the reservation")
			held.answer <- nil
			held.answer <- nil
			streams.Wait()
			assert.Equal(t, []string{"-leaves"}, held.sent()[2])
			assert.False(t, line.running)
		})
	})

	t.Run("WRK-232 a stream that leaves while it carries a call for others finishes the call", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			line, held := newHeldLine()
			ctx, cancel := context.WithCancel(t.Context())
			streams := tasks.New(t)
			streams.Go(func() {
				assert.NoError(t, line.wait(ctx, lineSlot("p1", "carries")), "its caller has the place and gives it back")
			})
			synctest.Wait()
			streams.Go(func() { assert.NoError(t, line.wait(t.Context(), lineSlot("p1", "waits"))) })
			synctest.Wait()
			cancel()
			held.answer <- nil
			held.answer <- nil
			streams.Wait()
			assert.Len(t, held.sent(), 2)
		})
	})

	t.Run("WRK-233 when Redis does not answer, the streams in line are refused with the call they waited for", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			line, held := newHeldLine()
			away := errors.New("no answer")
			var refused atomic.Int64
			streams := tasks.New(t)
			connect := func() {
				streams.Go(func() {
					if errors.Is(line.wait(t.Context(), lineSlot("p1", "x")), away) {
						refused.Add(1)
					}
				})
			}
			connect()
			synctest.Wait()
			for range 3 * slotCallMax {
				connect()
			}
			synctest.Wait()
			held.answer <- away
			synctest.Wait()
			require.EqualValues(t, 1, refused.Load(), "those who came during the call are asked for once")
			connect()
			synctest.Wait()
			held.answer <- away
			synctest.Wait()
			assert.EqualValues(t, 3*slotCallMax+1, refused.Load())
			held.answer <- nil
			streams.Wait()
			assert.Len(t, held.sent(), 3, "the one that came later got a call of its own")
		})
	})

	t.Run("WRK-233 a panic in a call refuses its streams and the line goes on", func(t *testing.T) {
		t.Parallel()
		broken := true
		line := newSlotLine(func(_ context.Context, slots []*slot) {
			if broken {
				panic("broken")
			}
			for _, s := range slots {
				s.err = nil
			}
		})
		require.Error(t, line.wait(t.Context(), lineSlot("p1", "a")))
		broken = false
		require.NoError(t, line.wait(t.Context(), lineSlot("p1", "b")))
	})
}

// callCount counts the calls to Redis and holds each for a while.
type callCount struct {
	calls atomic.Int64
	delay time.Duration
}

func (c *callCount) DialHook(next redis.DialHook) redis.DialHook { return next }

func (c *callCount) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		time.Sleep(c.delay)
		return next(ctx, cmd)
	}
}

func (c *callCount) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		c.calls.Add(1)
		time.Sleep(c.delay)
		return next(ctx, cmds)
	}
}

// gatewayOver is the limiter of one gateway, with the Redis client and adapter a process has.
func gatewayOver(t *testing.T, addr, limits string, hook redis.Hook, cfg redisadapter.Config) (*ConnectionLimiter, *redis.Client, *redisadapter.Adapter) {
	t.Helper()
	const pool = 4
	client := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true, PoolSize: pool})
	t.Cleanup(func() { _ = client.Close() })
	cfg.Connections = pool
	adapter := redisadapter.New(cfg)
	client.AddHook(adapter)
	if hook != nil {
		client.AddHook(hook)
	}
	h := newHarness(t, limits, ModeEnforce)
	return NewConnectionLimiter(NewGatewayLimits(h.svc, &settingsStore{}), client), client, adapter
}

// emulatorDeadline bounds a reservation call in the storms that count places. One call carries up to
// slotCallMax reservations in one script, which miniredis interprets in Go: under -race on a busy
// machine that takes longer than the deadline a real Redis is held to, and the call would end as a
// refusal the storm does not test. WRK-235 tests that deadline, and REST-491 tests that a busy pool
// leaves worker connections a connection of their own.
var emulatorDeadline = redisadapter.Config{GuardedCallTimeout: 10 * time.Second}

func fixedRedis(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	mr := miniredis.RunT(t)
	mr.SetTime(fixedNow)
	return mr
}

func TestConnectStorm(t *testing.T) {
	t.Parallel()
	const lease = time.Minute

	t.Run("WRK-230 a storm on a small pool that others keep busy refuses nobody and leaves nothing behind", func(t *testing.T) {
		t.Parallel()
		const streams = 2_000
		hook := &callCount{delay: 10 * time.Millisecond}
		l, client, adapter := gatewayOver(t, fixedRedis(t).Addr(), `{"default":{"workers":"unlimited","workers_per_key":2000}}`, hook, emulatorDeadline)

		ctx, stop := context.WithCancel(t.Context())
		others := tasks.New(t)
		for range 64 {
			others.Go(func() {
				for ctx.Err() == nil {
					client.Get(redisadapter.With(ctx, redisadapter.AuthLockout), "k")
				}
			})
		}
		connections := make([]domain.WorkerConnection, streams)
		errs := make([]error, streams)
		storm := tasks.New(t)
		for i := range streams {
			storm.Go(func() {
				connections[i], errs[i] = l.ReserveConnection(t.Context(), streamOf("p1", strconv.Itoa(i)), lease)
			})
		}
		storm.Wait()
		for _, err := range errs {
			require.NoError(t, err)
		}
		_, err := l.ReserveConnection(t.Context(), streamOf("p1", "one over"), lease)
		requireOver(t, err, LimitWorkersPerKey, streams)
		for _, connection := range connections {
			storm.Go(connection.Release)
		}
		storm.Wait()
		stop()
		others.Wait()

		assert.Less(t, hook.calls.Load(), int64(streams/10), "calls for connects and leaves")
		assert.Equal(t, redisadapter.StateClosed, adapter.State(redisadapter.ConnectionLimit))
		left, err := client.Exists(t.Context(), "usage:connections:p1", "usage:connections:p1:key:key-p1").Result()
		require.NoError(t, err)
		assert.Zero(t, left)
	})

	t.Run("WRK-234 a storm over two gateways fills the project and the keys exactly and passes neither", func(t *testing.T) {
		t.Parallel()
		const limits = `{"default":{"workers":100,"workers_per_key":30}}`
		mr := fixedRedis(t)
		var admitted [5]atomic.Int64
		storm := tasks.New(t)
		for gateway := range 2 {
			l, _, _ := gatewayOver(t, mr.Addr(), limits, nil, emulatorDeadline)
			for i := range 1_000 {
				storm.Go(func() {
					key := i % len(admitted)
					ref := streamUnder("p1", strconv.Itoa(key), strconv.Itoa(gateway)+"-"+strconv.Itoa(i))
					_, err := l.ReserveConnection(t.Context(), ref, lease)
					if err == nil {
						admitted[key].Add(1)
						return
					}
					var over *OverLimitError
					assert.ErrorAs(t, err, &over)
				})
			}
		}
		storm.Wait()

		var all int64
		for key := range admitted {
			all += admitted[key].Load()
			assert.LessOrEqual(t, admitted[key].Load(), int64(30), "key %d", key)
		}
		assert.EqualValues(t, 100, all)
	})

	t.Run("WRK-235 a Redis that is away refuses a storm within two calls and is asked again once it is back", func(t *testing.T) {
		t.Parallel()
		const deadline = 500 * time.Millisecond
		proxy, err := netfault.New(fixedRedis(t).Addr())
		require.NoError(t, err)
		t.Cleanup(proxy.Close)
		l, _, _ := gatewayOver(t, proxy.Addr(), `{"default":{"workers":"unlimited","workers_per_key":5000}}`, nil,
			redisadapter.Config{GuardedCallTimeout: deadline, Cooldown: deadline})
		open := streamOf("p1", "open")
		_, err = l.ReserveConnection(t.Context(), open, lease)
		require.NoError(t, err)

		proxy.Blackhole()
		const streams = 4 * slotCallMax
		var refused atomic.Int64
		storm := tasks.New(t)
		began := time.Now()
		for i := range streams {
			storm.Go(func() {
				_, err := l.ReserveConnection(t.Context(), streamOf("p1", strconv.Itoa(i)), lease)
				if errors.Is(err, ErrServiceDegraded) {
					refused.Add(1)
				}
			})
		}
		storm.Wait()
		assert.EqualValues(t, streams, refused.Load())
		// Four calls would have to fail one after the other if the line did not end with the first two.
		assert.Less(t, time.Since(began), 4*deadline)
		assert.Equal(t, []error{nil}, l.RenewConnections(t.Context(), []domain.WorkerConnectionRef{open}, lease), "the open stream stays")

		proxy.Heal()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, err := l.ReserveConnection(t.Context(), streamOf("p1", "after"), lease)
			assert.NoError(c, err)
		}, 10*time.Second, 50*time.Millisecond)
	})

	t.Run("WRK-232 a stream that is gone before it is counted takes no place", func(t *testing.T) {
		t.Parallel()
		l, client, _ := gatewayOver(t, fixedRedis(t).Addr(), "", nil, redisadapter.Config{})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := l.ReserveConnection(ctx, streamOf("p1", "gone"), lease)
		require.ErrorIs(t, err, context.Canceled)
		held, err := client.Exists(t.Context(), "usage:connections:p1").Result()
		require.NoError(t, err)
		assert.Zero(t, held)
	})
}
