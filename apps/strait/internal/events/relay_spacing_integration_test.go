//go:build integration

package events_test

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/events"
	"strait/internal/pubsub"
)

// arrivals records when each run's event reached the realtime sink, in order.
type arrivals struct {
	mu    sync.Mutex
	at    map[string]time.Time
	order []string
	// calls counts the batches the relay handed over, one per pass that published.
	calls int
}

func newArrivals() *arrivals { return &arrivals{at: make(map[string]time.Time)} }

func (a *arrivals) PublishBatch(_ context.Context, messages []pubsub.PubSubMessage) error {
	now := time.Now()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	for _, message := range messages {
		var envelope struct {
			Record struct {
				RunID string `json:"run_id"`
			} `json:"record"`
		}
		if err := json.Unmarshal(message.Data, &envelope); err != nil || envelope.Record.RunID == "" {
			continue
		}
		if _, seen := a.at[envelope.Record.RunID]; !seen {
			a.at[envelope.Record.RunID] = now
			a.order = append(a.order, envelope.Record.RunID)
		}
	}
	return nil
}

func (a *arrivals) arrival(id string) (time.Time, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	at, ok := a.at[id]
	return at, ok
}

func (a *arrivals) snapshot() (order []string, calls int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.order), a.calls
}

func (a *arrivals) waitFor(t *testing.T, id string, within time.Duration) time.Time {
	t.Helper()
	var at time.Time
	require.Eventually(t, func() bool {
		var ok bool
		at, ok = a.arrival(id)
		return ok
	}, within, time.Millisecond, "event %s was not delivered", id)
	return at
}

func (f outboxFixture) spacedRelay(t *testing.T, sink *arrivals, spacing time.Duration) *events.Relay {
	t.Helper()
	relay, _ := f.relay(t, func(c *events.Config) {
		c.Realtime = sink
		c.PassSpacing = spacing
		// A long poll leaves the notification as the only way to be woken.
		c.PollInterval = time.Minute
	})
	return relay
}

// TestRelayPassSpacing pins what the spacing between passes promises: a busy
// relay takes batches and not a pass per wake, an idle relay is not slowed, the
// delay stays a bound and not a loss, and order is kept.
func TestRelayPassSpacing(t *testing.T) {
	t.Run("EVT-016 a stream of commits is published in batches, in order", func(t *testing.T) {
		const (
			total   = 200
			spacing = 20 * time.Millisecond
		)
		f := newOutboxFixture(t)
		sink := newArrivals()
		f.run(t, f.spacedRelay(t, sink, spacing))
		f.publish(t, f.event("warm-up"))
		sink.waitFor(t, "warm-up", 10*time.Second)
		_, before := sink.snapshot()

		started := time.Now()
		for i := range total {
			f.publish(t, f.event("stream-"+strconv.Itoa(i)))
			time.Sleep(2 * time.Millisecond)
		}
		sink.waitFor(t, "stream-"+strconv.Itoa(total-1), 10*time.Second)
		elapsed := time.Since(started)

		order, calls := sink.snapshot()
		passes := calls - before
		// Two passes start at least a spacing apart, so the stream can have taken no
		// more than this many. The bound is the contract; it holds however busy the
		// machine is.
		limit := int(elapsed/spacing) + 3
		assert.LessOrEqual(t, passes, limit,
			"%d passes for %d events over %s with a spacing of %s", passes, total, elapsed, spacing)
		assert.Less(t, passes, total/2, "a pass should take several events")

		var got []string
		for _, id := range order {
			if id != "warm-up" {
				got = append(got, id)
			}
		}
		want := make([]string, total)
		for i := range want {
			want[i] = "stream-" + strconv.Itoa(i)
		}
		assert.Equal(t, want, got)
		// The sink gets an event before the relay marks it published.
		assert.Eventually(t, func() bool { return f.pending(t) == 0 }, 10*time.Second, 10*time.Millisecond)
	})

	t.Run("EVT-016 an event after an idle spell is not held back", func(t *testing.T) {
		const spacing = 400 * time.Millisecond
		f := newOutboxFixture(t)
		sink := newArrivals()
		f.run(t, f.spacedRelay(t, sink, spacing))
		f.publish(t, f.event("warm-up"))
		sink.waitFor(t, "warm-up", 10*time.Second)

		time.Sleep(spacing + 100*time.Millisecond)
		committed := time.Now()
		f.publish(t, f.event("idle"))
		delivered := sink.waitFor(t, "idle", 10*time.Second)

		assert.Less(t, delivered.Sub(committed), spacing/2,
			"the first event after the relay had been idle waited for the spacing")
	})

	t.Run("EVT-016 an event that follows a pass waits for the spacing and no longer", func(t *testing.T) {
		const spacing = 400 * time.Millisecond
		f := newOutboxFixture(t)
		sink := newArrivals()
		f.run(t, f.spacedRelay(t, sink, spacing))
		f.publish(t, f.event("warm-up"))
		sink.waitFor(t, "warm-up", 10*time.Second)
		time.Sleep(spacing + 100*time.Millisecond)

		f.publish(t, f.event("first"))
		sink.waitFor(t, "first", 10*time.Second)
		committed := time.Now()
		f.publish(t, f.event("second"))
		delivered := sink.waitFor(t, "second", 10*time.Second)

		wait := delivered.Sub(committed)
		assert.Greater(t, wait, spacing/2, "the second event did not wait for the spacing")
		assert.Less(t, wait, spacing+time.Second, "the second event waited far past the spacing")
	})

	t.Run("EVT-016 a backlog is not paced", func(t *testing.T) {
		f := newOutboxFixture(t)
		const total = 1500
		f.exec(t, `
			INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
			SELECT $1, 'run.state_changed', 'run', 'run-' || i, jsonb_build_object('run_id', 'run-' || i, 'state', 'queued')
			FROM generate_series(1, $2) AS i`, f.project, total)
		sink := newArrivals()
		// Three passes of a batch each. With the spacing applied between them they
		// would take most of fifteen seconds.
		relay, _ := f.relay(t, func(c *events.Config) {
			c.Realtime = sink
			c.PassSpacing = 5 * time.Second
			c.BatchSize = 500
			c.PollInterval = time.Minute
		})
		started := time.Now()
		f.run(t, relay)
		sink.waitFor(t, "run-"+strconv.Itoa(total), 4*time.Second)
		// The sink has the last batch before the pass that sent it has marked its rows
		// delivered, so the rows are counted once that pass commits, inside the bound.
		for f.pending(t) != 0 && time.Since(started) < 4*time.Second {
			time.Sleep(10 * time.Millisecond)
		}

		assert.Less(t, time.Since(started), 4*time.Second)
		assert.Zero(t, f.pending(t))
	})
}

// TestRelayDeliveryLatencyUnderLoad keeps the delivery latency of a relay that
// batches within the bound the write-to-dashboard path promises. The relay
// without a spacing is run beside it, so the log shows what the spacing costs.
// Latency is measured from the return of the commit to the realtime sink.
func TestRelayDeliveryLatencyUnderLoad(t *testing.T) {
	const total = 400
	for _, rate := range []struct {
		name  string
		every time.Duration
	}{
		{"100 commits a second", 10 * time.Millisecond},
		{"300 commits a second", 3333 * time.Microsecond},
	} {
		for name, spacing := range map[string]time.Duration{"no spacing": -1, "default spacing": 0} {
			t.Run("EVT-016 "+rate.name+", "+name, func(t *testing.T) {
				f := newOutboxFixture(t)
				sink := newArrivals()
				f.run(t, f.spacedRelay(t, sink, spacing))
				f.publish(t, f.event("warm-up"))
				sink.waitFor(t, "warm-up", 10*time.Second)
				// A busy host only adds delay, so the bound holds when any of a few rounds of
				// load meets it; a relay that is slower every round still fails.
				const rounds = 3
				var p99 time.Duration
				for round := range rounds {
					p99 = measureRelayLatency(t, f, sink, rate.every, total, "r"+strconv.Itoa(round))
					if spacing < 0 || p99 < 50*time.Millisecond {
						break
					}
				}
				if spacing >= 0 {
					assert.Less(t, p99, 50*time.Millisecond)
				}
			})
		}
	}
}

// measureRelayLatency commits total events at the given pace and returns the p99
// of their delivery latency, from the return of each commit to the sink.
func measureRelayLatency(t *testing.T, f outboxFixture, sink *arrivals, every time.Duration, total int, tag string) time.Duration {
	t.Helper()
	_, before := sink.snapshot()
	committed := make([]time.Time, total)
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for i := range total {
		<-ticker.C
		f.publish(t, f.event(tag+"-load-"+strconv.Itoa(i)))
		committed[i] = time.Now()
	}
	sink.waitFor(t, tag+"-load-"+strconv.Itoa(total-1), 10*time.Second)

	latencies := make([]time.Duration, total)
	for i := range total {
		at, ok := sink.arrival(tag + "-load-" + strconv.Itoa(i))
		require.True(t, ok)
		latencies[i] = at.Sub(committed[i])
	}
	slices.Sort(latencies)
	p50, p99 := latencies[total/2], latencies[total*99/100]
	_, calls := sink.snapshot()
	t.Logf("%s: %d commits at %s, %d passes: p50 %s p99 %s max %s",
		tag, total, every, calls-before, p50, p99, latencies[total-1])
	return p99
}
