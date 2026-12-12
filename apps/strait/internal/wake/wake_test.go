package wake

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recorder is the database a Waker sends through.
type recorder struct {
	mu    sync.Mutex
	sends []send
	// takes is how long one send lasts, and fails what the next send returns.
	takes time.Duration
	fails error
	// down fails every send.
	down bool
}

type send struct {
	at       time.Duration
	channels []string
}

type epoch struct{ start time.Time }

func (r *recorder) exec(start epoch) executor {
	return func(ctx context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
		channels, ok := args[0].([]string)
		if !ok {
			return pgconn.CommandTag{}, errors.New("channels are not a string slice")
		}
		r.mu.Lock()
		r.sends = append(r.sends, send{at: time.Since(start.start), channels: slices.Sorted(slices.Values(channels))})
		takes, fails := r.takes, r.fails
		r.fails = nil
		if r.down {
			fails = errors.New("database is down")
		}
		r.mu.Unlock()
		select {
		case <-time.After(takes):
		case <-ctx.Done():
			return pgconn.CommandTag{}, ctx.Err()
		}
		return pgconn.CommandTag{}, fails
	}
}

type executor func(context.Context, string, ...any) (pgconn.CommandTag, error)

func (e executor) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return e(ctx, sql, args...)
}

func (r *recorder) sent() []send {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sends)
}

// runWaker runs a Waker against r inside a synctest bubble and returns it with
// the function that stops it and waits for it.
func runWaker(t *testing.T, r *recorder) (w *Waker, stop func()) {
	t.Helper()
	waker := New(slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	start := epoch{start: time.Now()}
	go func() {
		defer close(done)
		waker.Run(ctx, r.exec(start))
	}()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
	t.Cleanup(stop)
	return waker, stop
}

func TestWakerCoalesces(t *testing.T) {
	t.Parallel()

	t.Run("EVT-016 a commit on a quiet node is sent at once", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{}
			w, _ := runWaker(t, r)

			w.owe(outboxBit)
			synctest.Wait()

			assert.Equal(t, []send{{at: 0, channels: []string{Outbox}}}, r.sent())
		})
	})

	t.Run("EVT-022 a burst inside the window is one notification per channel", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{}
			w, _ := runWaker(t, r)
			w.owe(outboxBit)
			synctest.Wait()

			for range 100 {
				w.owe(outboxBit)
				w.owe(runQueueBit)
			}
			time.Sleep(time.Second)
			synctest.Wait()

			assert.Equal(t, []send{
				{at: 0, channels: []string{Outbox}},
				{at: window, channels: []string{Outbox, RunQueue}},
			}, r.sent())
		})
	})

	t.Run("EVT-022 a steady stream sends at most once per window", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{}
			w, _ := runWaker(t, r)

			for range 1000 {
				w.owe(outboxBit)
				time.Sleep(window / 10)
			}
			time.Sleep(time.Second)
			synctest.Wait()

			sends := r.sent()
			require.NotEmpty(t, sends)
			assert.LessOrEqual(t, len(sends), 101)
			for i := 1; i < len(sends); i++ {
				assert.GreaterOrEqual(t, sends[i].at-sends[i-1].at, window)
			}
		})
	})

	t.Run("EVT-022 a stream of commits widens the pause to maxWindow and no further", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{}
			w, _ := runWaker(t, r)

			for range 2000 {
				w.owe(runQueueBit)
				time.Sleep(time.Millisecond)
			}
			synctest.Wait()

			sends := r.sent()
			require.Greater(t, len(sends), 10)
			gaps := make([]time.Duration, 0, len(sends))
			for i := 1; i < len(sends); i++ {
				gaps = append(gaps, sends[i].at-sends[i-1].at)
			}
			assert.Equal(t, window, gaps[0], "the first pause is the quiet one")
			assert.Equal(t, 2*window, gaps[1], "each pause that ends with a commit owed doubles")
			for _, gap := range gaps[len(gaps)-8:] {
				assert.Equal(t, maxWindow, gap, "a steady stream settles at maxWindow")
			}
			for _, gap := range gaps {
				assert.LessOrEqual(t, gap, maxWindow)
			}
			assert.LessOrEqual(t, len(sends), int(2*time.Second/maxWindow)+8,
				"a stream of a commit a millisecond is a notification per maxWindow, not per window")
		})
	})

	t.Run("EVT-016 a commit after a quiet spell is sent at once and starts again from window", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{}
			w, _ := runWaker(t, r)
			for range 500 {
				w.owe(runQueueBit)
				time.Sleep(time.Millisecond)
			}
			time.Sleep(time.Second)
			synctest.Wait()
			before := len(r.sent())

			w.owe(outboxBit)
			synctest.Wait()
			w.owe(outboxBit)
			time.Sleep(window)
			synctest.Wait()

			sends := r.sent()[before:]
			require.Len(t, sends, 2)
			assert.Equal(t, window, sends[1].at-sends[0].at, "the pause after a quiet spell is window again")
		})
	})

	t.Run("DUR-065 a commit made while a notification is in flight gets its own", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{takes: 50 * time.Millisecond}
			w, _ := runWaker(t, r)
			w.owe(outboxBit)
			time.Sleep(10 * time.Millisecond)

			w.owe(outboxBit)
			time.Sleep(time.Second)
			synctest.Wait()

			assert.Len(t, r.sent(), 2)
		})
	})

	t.Run("DUR-421 a failed notification is sent again, with the commits made meanwhile", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{fails: errors.New("database is down")}
			w, _ := runWaker(t, r)
			w.owe(outboxBit)
			time.Sleep(firstRetry / 2)
			w.owe(runQueueBit)
			time.Sleep(time.Minute)

			assert.Equal(t, []send{
				{at: 0, channels: []string{Outbox}},
				{at: firstRetry, channels: []string{Outbox, RunQueue}},
			}, r.sent(), "once it succeeded it is not sent again")
		})
	})

	t.Run("DUR-421 a database that stays down gets one try a second", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{down: true}
			w, _ := runWaker(t, r)
			w.owe(outboxBit)
			time.Sleep(10 * time.Second)
			tries := len(r.sent())
			assert.InDelta(t, 14, tries, 1)
			r.mu.Lock()
			r.down = false
			r.mu.Unlock()
			time.Sleep(time.Minute)

			sends := r.sent()
			require.Len(t, sends, tries+1)
			assert.Less(t, sends[tries].at, 11*time.Second+time.Millisecond)
		})
	})

	t.Run("a notification that hangs is given up on", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{takes: time.Hour}
			w, _ := runWaker(t, r)
			w.owe(outboxBit)
			time.Sleep(sendTimeout + firstRetry)
			synctest.Wait()

			assert.Len(t, r.sent(), 2)
		})
	})

	t.Run("stopping sends what is still owed", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{}
			w, stop := runWaker(t, r)
			w.owe(outboxBit)
			synctest.Wait()

			w.owe(runQueueBit)
			stop()

			sends := r.sent()
			require.Len(t, sends, 2)
			assert.Equal(t, []string{RunQueue}, sends[1].channels)
		})
	})

	t.Run("nothing owed sends nothing", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			r := &recorder{}
			_, stop := runWaker(t, r)
			time.Sleep(time.Minute)
			stop()

			assert.Empty(t, r.sent())
		})
	})
}
