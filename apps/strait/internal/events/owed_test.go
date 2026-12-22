package events

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
)

// owedLeader is a relay that leads, with the memory of one leader and a clock the
// test moves.
type owedLeader struct {
	t       *testing.T
	project string
	memory  *relayMemory
	relay   *Relay
	live    *relayRecorder
	sinks   sinkStates
	clock   time.Time
	seq     int
}

func newOwedLeader(t *testing.T, configure ...func(*Config)) *owedLeader {
	t.Helper()
	l := &owedLeader{t: t, project: testutil.ID("owed-project"), memory: newRelayMemory(), clock: time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC)}
	l.memory.subscriptions = []domain.WebhookSubscription{relaySubscription(l.project, "https://example.com/hook", "*")}
	l.memory.channels = []domain.NotificationChannel{relayChannel(l.project)}
	l.memory.drainProjects = []string{l.project}
	l.relay, l.live = newTestRelay(t, l.memory, append([]func(*Config){func(c *Config) {
		c.Now = func() time.Time { return l.clock }
	}}, configure...)...)
	return l
}

// finish commits the event of a new run that completed.
func (l *owedLeader) finish(run string) store.OutboxEvent {
	l.t.Helper()
	return l.commit(run, topicRunStateChanged, "completed")
}

func (l *owedLeader) commit(run, topic, state string) store.OutboxEvent {
	l.t.Helper()
	l.seq++
	e := relayRunEvent(l.t, l.seq, l.project, testutil.ID(run), topic, state)
	l.memory.events = append(l.memory.events, e)
	return e
}

// turn is what a leader does each time it wakes.
func (l *owedLeader) turn() {
	l.t.Helper()
	_, err := l.relay.drainCounting(l.t.Context(), 1, &l.sinks, nil, false)
	require.NoError(l.t, err)
}

// wait moves the clock a second at a time and gives the leader a turn at each.
func (l *owedLeader) wait(d time.Duration) {
	l.t.Helper()
	for range int(d / time.Second) {
		l.clock = l.clock.Add(time.Second)
		l.turn()
	}
}

// got is the ids of the events each sink has, in the order it got them.
func (l *owedLeader) got() map[string][]string {
	byRun := func(run string) string {
		e, _ := lo.Find(l.memory.events, func(e store.OutboxEvent) bool { return e.AggregateID == run })
		return e.ID
	}
	return map[string][]string{
		sinkWebhook: lo.Map(l.memory.webhooks, func(d domain.WebhookDelivery, _ int) string { return d.EventID }),
		sinkNotification: lo.Map(l.memory.notifications, func(d domain.NotificationDelivery, _ int) string {
			return d.DedupeKey[len("event:") : len("event:")+36]
		}),
		sinkLogDrain:  lo.Map(l.memory.drainRuns, func(d store.OutboxLogDrainRun, _ int) string { return d.EventID }),
		sinkAudit:     lo.Map(l.memory.audits, func(a domain.AuditEvent, _ int) string { return a.ID }),
		sinkRealtime:  envelopeIDs(l.t, l.live.messages),
		"run streams": lo.Map(l.live.statuses, func(m pubsub.PubSubMessage, _ int) string { return byRun(m.Channel[len(domain.RunStreamChannel("")):]) }),
	}
}

var errSinkDown = errors.New("the sink is down")

// An hour with one sink down, a run finishing every ten seconds. The clock is the
// test's, so no time passes.
func TestEVT239_ASinkThatIsDownForAnHourHoldsBackNoOther(t *testing.T) {
	t.Parallel()
	for name, broken := range map[string]string{
		"webhooks": sinkWebhook, "notifications": sinkNotification, "log drains": sinkLogDrain, "the record": sinkAudit,
	} {
		t.Run(name+" down", func(t *testing.T) {
			t.Parallel()
			l := newOwedLeader(t)
			l.memory.fail[map[string]string{
				sinkWebhook: "webhook", sinkNotification: "notification", sinkLogDrain: "log drain", sinkAudit: "audit",
			}[broken]] = errSinkDown

			all := make([]string, 0, 360)
			for i := range 360 {
				all = append(all, l.finish(fmt.Sprintf("owed-run-%d", i)).ID)
				l.turn()
				for sink, got := range l.got() {
					if sink == broken {
						require.Empty(t, got)
						continue
					}
					require.Equal(t, all, got, "%s has every event at once while %s is down", sink, broken)
				}
				l.wait(10 * time.Second)
			}
			require.Len(t, l.memory.samples, 360)
			require.Len(t, l.memory.owed, 360)
			assert.False(t, slices.ContainsFunc(l.memory.owed, func(o store.OwedSinkEvent) bool { return o.Failed || o.Attempts > 0 }),
				"an outage counts against no event")

			clear(l.memory.fail)
			l.wait(sinkMaxBackoff + owedCheckInterval)

			assert.Empty(t, l.memory.owed, "the sink has caught up within its longest wait")
			got := l.got()[broken]
			assert.ElementsMatch(t, all, got, "nothing is lost and nothing is written twice")
			late := l.finish("owed-run-after")
			l.turn()
			assert.Contains(t, l.got()[broken], late.ID, "the passes write to it again")
		})
	}

	t.Run("live updates down", func(t *testing.T) {
		t.Parallel()
		l := newOwedLeader(t, func(c *Config) { c.Realtime = downRealtime{} })
		event := l.finish("owed-run-live")
		l.turn()
		for _, sink := range []string{sinkWebhook, sinkNotification, sinkLogDrain, sinkAudit} {
			assert.Equal(t, []string{event.ID}, l.got()[sink], sink)
		}
		assert.Len(t, l.memory.samples, 1)
		assert.Empty(t, l.memory.owed, "a client reads the current state when it connects again")
	})

	t.Run("ClickHouse down", func(t *testing.T) {
		t.Parallel()
		analytics := &downAnalytics{}
		l := newOwedLeader(t, func(c *Config) { c.Analytics = analytics })
		all := make([]string, 0, 5)
		for i := range 5 {
			all = append(all, l.finish(fmt.Sprintf("owed-run-export-%d", i)).ID)
			l.turn()
			require.Error(t, l.relay.ExportPending(t.Context()))
			for _, sink := range []string{sinkWebhook, sinkNotification, sinkLogDrain, sinkAudit, sinkRealtime} {
				assert.Equal(t, all, l.got()[sink], sink)
			}
		}
		assert.Empty(t, l.memory.exported, "the events wait for ClickHouse")
	})
}

type downRealtime struct{}

func (downRealtime) PublishBatch(context.Context, []pubsub.PubSubMessage) error { return errSinkDown }

type downAnalytics struct{}

func (*downAnalytics) Insert(context.Context, clickhouse.Batch, []any) error { return errSinkDown }

func TestEVT239_ASinkGetsWhatItIsOwedInOrderAndOnce(t *testing.T) {
	t.Parallel()

	t.Run("later events of an object wait behind the owed one", func(t *testing.T) {
		t.Parallel()
		l := newOwedLeader(t)
		l.memory.fail["webhook"] = errSinkDown
		first := l.commit("owed-run-order", topicRunStateChanged, "running")
		l.turn()
		// The sink works again, and the passes may write to it.
		clear(l.memory.fail)
		l.sinks = sinkStates{}
		second := l.commit("owed-run-order", topicRunStateChanged, "completed")
		other := l.finish("owed-run-other")

		l.turn()
		assert.Equal(t, []string{other.ID}, l.got()[sinkWebhook])
		l.wait(3 * time.Second)

		assert.Equal(t, []string{other.ID, first.ID, second.ID}, l.got()[sinkWebhook])
		assert.Empty(t, l.memory.owed)
	})

	t.Run("a retry that does not commit writes nothing", func(t *testing.T) {
		t.Parallel()
		l := newOwedLeader(t)
		l.memory.fail["job stats"] = errSinkDown
		l.finish("owed-run-once")
		l.turn()
		clear(l.memory.fail)
		l.memory.fail["settle owed"] = errors.New("the commit is lost")
		l.wait(3 * time.Second)
		require.Empty(t, l.memory.samples)

		clear(l.memory.fail)
		l.wait(3 * time.Second)
		assert.Len(t, l.memory.samples, 1, "a rollup adds, so a second write would count the run twice")
		assert.Empty(t, l.memory.owed)
	})

	t.Run("a relay that takes over finds what its sinks are owed", func(t *testing.T) {
		t.Parallel()
		l := newOwedLeader(t)
		l.memory.fail["webhook"] = errSinkDown
		event := l.finish("owed-run-successor")
		l.turn()
		clear(l.memory.fail)
		l.clock = l.clock.Add(2 * time.Second)
		l.sinks = sinkStates{}

		l.turn()
		assert.Equal(t, []string{event.ID}, l.got()[sinkWebhook])
	})

	t.Run("a replaced relay writes nothing it owes", func(t *testing.T) {
		t.Parallel()
		l := newOwedLeader(t)
		l.memory.fail["webhook"] = errSinkDown
		l.finish("owed-run-fenced")
		l.turn()
		clear(l.memory.fail)
		l.clock = l.clock.Add(2 * time.Second)
		l.memory.replaced = true

		_, err := l.relay.retryOwed(t.Context(), 1, &l.sinks)
		require.ErrorIs(t, err, errFenced)
		assert.Empty(t, l.memory.webhooks)
	})

	t.Run("an event nobody asks for any more is cleared", func(t *testing.T) {
		t.Parallel()
		l := newOwedLeader(t)
		l.memory.fail["webhook"] = errSinkDown
		l.finish("owed-run-unsubscribed")
		l.finish("owed-run-purged")
		l.turn()
		l.memory.subscriptions, l.memory.events = nil, l.memory.events[:1]

		l.wait(3 * time.Second)
		assert.Empty(t, l.memory.owed)
		assert.Empty(t, l.memory.webhooks)
	})
}

func TestEVT239_OnlyAnEventAtFaultIsGivenUpOn(t *testing.T) {
	t.Parallel()
	l := newOwedLeader(t, func(c *Config) { c.MaxAttempts = 3 })
	l.memory.poisoned = testutil.ID("owed-run-poison")
	poison := l.commit("owed-run-poison", topicRunStateChanged, "running")
	behind := l.commit("owed-run-poison", topicRunStateChanged, "completed")
	for i := range 21 {
		l.finish(fmt.Sprintf("owed-run-fine-%d", i))
		l.turn()
		l.clock = l.clock.Add(time.Second)
		if slices.ContainsFunc(l.memory.owed, func(o store.OwedSinkEvent) bool { return o.Failed }) {
			l.memory.poisoned = ""
		}
	}
	l.wait(5 * time.Second)

	require.Len(t, l.memory.owed, 1)
	assert.Equal(t, poison.ID, l.memory.owed[0].EventID)
	assert.True(t, l.memory.owed[0].Failed, "the sink took other rows between the tries")
	assert.Equal(t, 3, l.memory.owed[0].Attempts)
	assert.Contains(t, l.got()[sinkWebhook], behind.ID, "the next event of the object goes on")
	assert.Len(t, l.memory.audits, 22, "the other sinks have them all")
}

// One event at fault in a sink that gets little else looks like an outage.
func TestEVT239_AnEventAtFaultDelaysItsQuietSinkByAFewSeconds(t *testing.T) {
	t.Parallel()
	l := newOwedLeader(t)
	l.memory.poisoned = testutil.ID("owed-run-poison")
	l.commit("owed-run-poison", topicRunStateChanged, "completed")
	l.turn()
	l.wait(2 * time.Minute)
	require.Len(t, l.memory.owed, 1)
	assert.LessOrEqual(t, l.memory.owed[0].Attempts, 1, "nothing shows that the sink works")

	fine := l.finish("owed-run-fine")
	l.turn()
	l.wait(sinkRefusedBackoff + owedCheckInterval)
	assert.Equal(t, []string{fine.ID}, l.got()[sinkWebhook])
}

func TestEVT239_ASinkThatDoesNotAnswerIsTriedSparingly(t *testing.T) {
	t.Parallel()
	for name, refusal := range map[string]*pgconn.PgError{
		"a lock that is not had":         {Code: "55P03"},
		"a statement that runs too long": {Code: "57014", Message: "canceling statement due to statement timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newOwedLeader(t)
			l.memory.fail["webhook"] = refusal
			for i := range 50 {
				l.finish(fmt.Sprintf("owed-run-%d", i))
			}

			l.turn()
			assert.Equal(t, []int{50, 50}, l.memory.webhookInserts, "one try with the others, one alone, and the transaction goes on")
			l.wait(time.Minute)

			tries := l.memory.webhookInserts[2:]
			assert.LessOrEqual(t, len(tries), 14, "about one wait for each backoff")
			assert.Equal(t, 1, slices.Max(tries), "with one event")
			assert.Len(t, l.memory.notifications, 50)
			assert.Positive(t, l.memory.limited, "a retry shortens its time limits")

			clear(l.memory.fail)
			l.wait(sinkMaxBackoff + 2*time.Second)
			assert.Len(t, l.memory.webhooks, 50)
			assert.Empty(t, l.memory.owed)
		})
	}

	t.Run("a sink that refuses every row is probed with a few", func(t *testing.T) {
		t.Parallel()
		l := newOwedLeader(t)
		l.memory.fail["webhook"] = errSinkDown
		for i := range 50 {
			l.finish(fmt.Sprintf("owed-run-%d", i))
		}
		l.turn()
		assert.Equal(t, []int{50, 50, 1, 1, 1, 1, 1}, l.memory.webhookInserts)
		l.finish("owed-run-later")
		l.turn()
		assert.Len(t, l.memory.webhookInserts, 7, "the passes leave it alone until a retry")
	})
}

func TestEVT239_AHealthyPassCostsNothingMore(t *testing.T) {
	t.Parallel()
	l := newOwedLeader(t)
	for i := range 100 {
		l.finish(fmt.Sprintf("owed-run-%d", i))
	}
	l.turn()
	assert.Equal(t, 1, l.memory.savepoints)
	assert.Zero(t, l.memory.limited)
	assert.Empty(t, l.memory.owed)
}
