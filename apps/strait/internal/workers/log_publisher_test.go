package workers

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pubsub"
	"strait/internal/testutil/tasks"
)

// runLogPublisher runs p until the returned stop function is called.
func runLogPublisher(tb testing.TB, p *logPublisher) (stop func()) {
	tb.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	wg := tasks.New(tb)
	wg.Go(func() { p.run(ctx) })
	return func() {
		cancel()
		wg.Wait()
	}
}

func logMessage(i int) pubsub.PubSubMessage {
	return pubsub.PubSubMessage{Channel: "worker:log:run-1", Data: fmt.Appendf(nil, `{"message":"%d"}`, i)}
}

func numbered(from, to int) []string {
	var out []string
	for i := from; i < to; i++ {
		out = append(out, strconv.Itoa(i))
	}
	return out
}

// blockedLogPublisher returns a running publisher whose first publish is held
// until release is called.
func blockedLogPublisher(tb testing.TB, capacity int) (p *logPublisher, rec *batchRecorder, release, stop func()) {
	tb.Helper()
	rec = &batchRecorder{gate: make(chan struct{}), entered: make(chan struct{}, 64)}
	p = newLogPublisher(rec, capacity)
	stop = runLogPublisher(tb, p)
	p.enqueue(context.Background(), logMessage(0))
	<-rec.entered
	return p, rec, func() { close(rec.gate) }, stop
}

func TestLogPublisher(t *testing.T) {
	t.Parallel()

	t.Run("WRK-061 lines queued while a publish is in flight go out in one batch, in order", func(t *testing.T) {
		t.Parallel()
		p, rec, release, stop := blockedLogPublisher(t, 128)
		for i := 1; i <= 50; i++ {
			p.enqueue(context.Background(), logMessage(i))
		}

		release()
		stop()

		rec.mu.Lock()
		batches := len(rec.batches)
		rec.mu.Unlock()
		assert.Equal(t, 2, batches)
		assert.Equal(t, numbered(0, 51), rec.lines(t))
	})

	t.Run("WRK-062 a full queue drops lines instead of holding the receive loop", func(t *testing.T) {
		t.Parallel()
		p, rec, release, stop := blockedLogPublisher(t, 4)

		dropped := 0
		start := time.Now()
		for i := 1; i <= 10; i++ {
			if !p.enqueue(context.Background(), logMessage(i)) {
				dropped++
			}
		}
		assert.Less(t, time.Since(start), time.Second)

		release()
		stop()
		assert.Equal(t, 6, dropped)
		assert.Equal(t, numbered(0, 5), rec.lines(t))
	})

	t.Run("WRK-061 a drain returns once every line queued before it is published", func(t *testing.T) {
		t.Parallel()
		p, rec, release, stop := blockedLogPublisher(t, 16)
		defer stop()
		p.enqueue(context.Background(), logMessage(1))

		drained := make(chan struct{})
		go func() {
			p.drain(context.Background(), "worker:log:run-1")
			close(drained)
		}()
		select {
		case <-drained:
			require.FailNow(t, "drain returned with lines still queued")
		case <-time.After(50 * time.Millisecond):
		}
		release()
		<-drained

		assert.Equal(t, numbered(0, 2), rec.lines(t))
	})

	t.Run("WRK-213 a drain does not wait for the lines of other runs", func(t *testing.T) {
		t.Parallel()
		p, _, release, stop := blockedLogPublisher(t, 16)
		defer stop()
		defer release()

		started := time.Now()
		p.drain(context.Background(), "worker:log:run-2")

		assert.Less(t, time.Since(started), 100*time.Millisecond)
	})

	t.Run("WRK-061 a drain does not wait for a publisher that has stopped", func(t *testing.T) {
		t.Parallel()
		rec := &batchRecorder{}
		p := newLogPublisher(rec, 4)
		stop := runLogPublisher(t, p)
		stop()
		p.enqueue(context.Background(), logMessage(1))

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		p.drain(ctx, "worker:log:run-1")

		require.NoError(t, ctx.Err())
	})
}
