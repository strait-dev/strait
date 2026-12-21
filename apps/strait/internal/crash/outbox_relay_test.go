//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

const (
	// relayPollBound covers the relay's 250 ms poll and a takeover, with room for
	// a slow machine.
	relayPollBound = 5 * time.Second
	// relayDashboardBound is the write to dashboard p99 bar.
	relayDashboardBound = time.Second
)

// relayStack is a stack with two relays.
type relayStack struct {
	*Stack

	a, b *Process
}

func startRelayStack(t *testing.T, relayEnv map[string]string) relayStack {
	t.Helper()
	s := Start(t, Config{Processes: RelayProcesses(relayEnv), Endpoint: EndpointConfig{Dedupe: true}})
	watchPipelines(t, s)
	return relayStack{Stack: s, a: s.Process("relay-a"), b: s.Process("relay-b")}
}

// leaderA makes relay-a lead and relay-b follow, and prepares a project whose
// events reach every sink.
func (s relayStack) leaderA(ctx context.Context, t *testing.T) *RelayProject {
	t.Helper()
	require.NoError(t, s.ElectRelay(ctx, s.a, s.b))
	p, err := s.NewRelayProject(ctx)
	require.NoError(t, err)
	return p
}

// holdAt closes a gate that is removed when the test ends.
func (s relayStack) holdAt(ctx context.Context, t *testing.T, point RelayPoint) *RelayGate {
	t.Helper()
	gate, err := s.HoldRelayAt(ctx, point)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, gate.Remove(context.WithoutCancel(ctx))) })
	return gate
}

// killAtGate kills the relay held at the gate and lets the database end the
// transaction the dead process left open.
func (s relayStack) killAtGate(ctx context.Context, t *testing.T, p *Process, gate *RelayGate, backend int32) {
	t.Helper()
	require.NoError(t, p.Kill())
	require.NoError(t, gate.Release(ctx))
	require.NoError(t, s.WaitBackendGone(ctx, backend))
}

func relayRunIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = uuid.NewString()
	}
	return ids
}

func publishRuns(ctx context.Context, t *testing.T, p *RelayProject, runIDs ...string) []string {
	t.Helper()
	ids, err := p.Publish(ctx, runIDs...)
	require.NoError(t, err)
	return ids
}

func requirePublished(ctx context.Context, t *testing.T, p *RelayProject, within time.Duration) time.Duration {
	t.Helper()
	took, err := p.WaitPublished(ctx, within)
	require.NoError(t, err)
	return took
}

// assertNothingCommitted checks that an unfinished pass is invisible: every
// event is still pending and no sink has a row.
func assertNothingCommitted(ctx context.Context, t *testing.T, p *RelayProject, pending int) {
	t.Helper()
	sinks, err := p.Sinks(ctx)
	require.NoError(t, err)
	assert.Equal(t, pending, sinks.Pending, "events still to publish")
	assert.Empty(t, sinks.Audits, "audit entries")
	assert.Empty(t, sinks.Webhooks, "webhook deliveries")
	assert.Empty(t, sinks.Notifications, "notification deliveries")
}

// assertDeliveredOnce checks that every event, and nothing else, left one row in
// each durable sink.
func assertDeliveredOnce(ctx context.Context, t *testing.T, p *RelayProject, ids []string) {
	t.Helper()
	sinks, err := p.Sinks(ctx)
	require.NoError(t, err)
	assert.Zero(t, sinks.Pending, "events still to publish")
	assert.ElementsMatch(t, ids, sinks.Audits, "audit entries")
	assert.ElementsMatch(t, p.WebhookKeys(ids), sinks.Webhooks, "webhook deliveries")
	assert.ElementsMatch(t, p.NotificationKeys(ids), sinks.Notifications, "notification deliveries")
}

// TestOutboxRelayLeaderKill kills the leading relay at exact points of a pass
// and between passes, and checks what the successor publishes.
func TestOutboxRelayLeaderKill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	s := startRelayStack(t, nil)

	t.Run("EVT-039 DUR-063 a leader killed before its commit leaves no delivery row, and the successor writes each once", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		runs := relayRunIDs(3)
		gate := s.holdAt(ctx, t, RelayAfterDeliveryRows(runs[2]))
		ids := publishRuns(ctx, t, p, runs...)
		backend, err := gate.WaitHeld(ctx)
		require.NoError(t, err)
		assertNothingCommitted(ctx, t, p, len(ids))

		s.killAtGate(ctx, t, s.a, gate, backend)

		requirePublished(ctx, t, p, RelayFailoverBound)
		assertDeliveredOnce(ctx, t, p, ids)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids))
		assert.Equal(t, ids, p.Feed.Seen())
		assert.Len(t, p.Feed.Updates(), len(ids), "the killed leader had not reached Redis")
	})

	t.Run("EVT-040 a leader killed after the Redis publish makes the successor publish the same ids again", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		gate := s.holdAt(ctx, t, RelayBeforeMark())
		ids := publishRuns(ctx, t, p, relayRunIDs(3)...)
		backend, err := gate.WaitHeld(ctx)
		require.NoError(t, err)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids), "the dashboard has the events before the commit")
		assertNothingCommitted(ctx, t, p, len(ids))

		s.killAtGate(ctx, t, s.a, gate, backend)

		requirePublished(ctx, t, p, RelayFailoverBound)
		assertDeliveredOnce(ctx, t, p, ids)
		require.Eventually(t, func() bool { return len(p.Feed.Updates()) == 2*len(ids) }, relayPollBound, 20*time.Millisecond)
		for _, id := range ids {
			assert.Equal(t, 2, p.Feed.Counts()[id], "event %s", id)
		}
		assert.Equal(t, ids, p.Feed.Seen(), "a client that drops repeats sees each once, in order")
	})

	t.Run("EVT-041 a leader killed after its commit leaves nothing to publish again", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		ids := publishRuns(ctx, t, p, relayRunIDs(3)...)
		requirePublished(ctx, t, p, relayPollBound)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids))
		before := make(map[string]RelayRow, len(ids))
		for _, id := range ids {
			row, err := s.RelayRow(ctx, id)
			require.NoError(t, err)
			before[id] = row
		}

		_, err := s.KillRelayLeader(ctx, s.a)
		require.NoError(t, err)
		// A later event proves the successor ran a pass of its own.
		later := publishRuns(ctx, t, p, uuid.NewString())
		requirePublished(ctx, t, p, relayPollBound)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, later))

		for _, id := range ids {
			row, err := s.RelayRow(ctx, id)
			require.NoError(t, err)
			assert.Equal(t, before[id], row, "event %s was touched again", id)
			assert.Equal(t, 1, p.Feed.Counts()[id], "event %s", id)
		}
		assertDeliveredOnce(ctx, t, p, append(slices.Clone(ids), later...))
	})

	t.Run("EVT-042 DUR-063 a leader killed in the middle of a 500 event batch rolls all of it back", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		// 50 runs of 10 events, with one event in the middle on a run of its own
		// for the gate to hold at. One commit makes them one batch.
		runs := relayRunIDs(50)
		batch := make([]string, 500)
		for i := range batch {
			batch[i] = runs[i%len(runs)]
		}
		middle := uuid.NewString()
		batch[250] = middle
		gate := s.holdAt(ctx, t, RelayAfterDeliveryRows(middle))
		ids := publishRuns(ctx, t, p, batch...)
		backend, err := gate.WaitHeld(ctx)
		require.NoError(t, err)
		assertNothingCommitted(ctx, t, p, len(ids))

		s.killAtGate(ctx, t, s.a, gate, backend)

		requirePublished(ctx, t, p, RelayFailoverBound)
		assertDeliveredOnce(ctx, t, p, ids)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids))
		assert.Equal(t, ids, p.Feed.Seen(), "seq order")
		assert.Len(t, p.Feed.Updates(), len(ids))
	})

	t.Run("EVT-048 DUR-063 the successor takes over inside the failover bar and drains the backlog", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		fence, err := s.RelayFence(ctx)
		require.NoError(t, err)

		killed := time.Now()
		require.NoError(t, s.a.Kill())
		ids := make([]string, 0, 3*400)
		for range 3 {
			ids = append(ids, publishRuns(ctx, t, p, relayRunIDs(400)...)...)
		}
		_, err = s.WaitRelayTakeover(ctx, fence)
		require.NoError(t, err)
		takeover := time.Since(killed)
		requirePublished(ctx, t, p, RelayFailoverBound)
		drained := time.Since(killed)

		t.Logf("takeover seen %s after the kill, %d events drained after %s", takeover.Round(time.Millisecond), len(ids), drained.Round(time.Millisecond))
		assert.Less(t, drained, RelayFailoverBound)
		assertDeliveredOnce(ctx, t, p, ids)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids))
		assert.Equal(t, ids, p.Feed.Seen())
	})

	t.Run("EVT-051 EVT-239 an event a sink is owed keeps its attempts and next attempt time across a kill", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		stuck := uuid.NewString()
		repair, err := s.FailRelayDelivery(ctx, stuck)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, repair(context.WithoutCancel(ctx))) })
		first := publishRuns(ctx, t, p, stuck)[0]
		second := publishRuns(ctx, t, p, stuck)[0]
		ids := []string{first, second}

		// A try counts when the sink took another row since the last one, so other runs go on. The fourth
		// attempt backs off 8 s, long enough to kill and take over.
		var before RelayOwed
		for deadline := time.Now().Add(time.Minute); before.Attempts < 4; time.Sleep(250 * time.Millisecond) {
			require.True(t, time.Now().Before(deadline), "attempts: %d", before.Attempts)
			ids = append(ids, publishRuns(ctx, t, p, uuid.NewString())...)
			before, _, err = s.RelayOwed(ctx, first)
			require.NoError(t, err)
		}

		_, err = s.KillRelayLeader(ctx, s.a)
		require.NoError(t, err)
		later := publishRuns(ctx, t, p, uuid.NewString())[0]
		ids = append(ids, later)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, []string{later}), "the successor ran a pass")

		after, owed, err := s.RelayOwed(ctx, first)
		require.NoError(t, err)
		require.True(t, owed)
		assert.Equal(t, before, after, "the successor tried the event before it was due")
		held, owed, err := s.RelayOwed(ctx, second)
		require.NoError(t, err)
		assert.True(t, owed, "a later event of the run passed the owed one")
		assert.Zero(t, held.Attempts)
		requirePublished(ctx, t, p, RelayFailoverBound)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids), "the other sinks have every event")

		require.NoError(t, repair(ctx))
		require.Eventually(t, func() bool {
			_, owed, err := s.RelayOwed(ctx, second)
			return err == nil && !owed
		}, RelayFailoverBound, 100*time.Millisecond)
		assert.False(t, time.Now().Before(before.NextAttemptAt), "written before it was due at %s", before.NextAttemptAt)
		assertDeliveredOnce(ctx, t, p, ids)
		assert.Equal(t, []string{first, second}, p.Feed.SeenOf([]string{first, second}))
	})

	t.Run("EVT-056 DUR-064 a handover while an event of a run is in flight keeps the run's order", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		run, other := uuid.NewString(), uuid.NewString()
		gate := s.holdAt(ctx, t, RelayBeforeMark())
		inFlight := publishRuns(ctx, t, p, run)
		backend, err := gate.WaitHeld(ctx)
		require.NoError(t, err)
		// These commit while the first is published but not marked.
		second := publishRuns(ctx, t, p, run)
		unrelated := publishRuns(ctx, t, p, other)
		third := publishRuns(ctx, t, p, run)

		s.killAtGate(ctx, t, s.a, gate, backend)

		requirePublished(ctx, t, p, RelayFailoverBound)
		ofRun := slices.Concat(inFlight, second, third)
		all := slices.Concat(ofRun, unrelated)
		assertDeliveredOnce(ctx, t, p, all)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, all))
		assert.Equal(t, ofRun, p.Feed.SeenOf(ofRun))
	})

	t.Run("DUR-065 a commit whose notification is never sent is published by the poll", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		require.NoError(t, s.relayExec(ctx, `ALTER TABLE event_outbox DISABLE TRIGGER event_outbox_notify`))
		t.Cleanup(func() {
			assert.NoError(t, s.relayExec(context.WithoutCancel(ctx), `ALTER TABLE event_outbox ENABLE TRIGGER event_outbox_notify`))
		})

		ids := publishRuns(ctx, t, p, relayRunIDs(3)...)

		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids))
		requirePublished(ctx, t, p, relayPollBound)
		assertDeliveredOnce(ctx, t, p, ids)
	})

	t.Run("DUR-065 a commit made while the listening session is down still reaches the dashboard", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		leader, err := s.RelayLeader(ctx)
		require.NoError(t, err)
		require.NoError(t, s.TerminateBackend(ctx, leader.PID))

		ids := publishRuns(ctx, t, p, relayRunIDs(3)...)

		require.NoError(t, p.Feed.Wait(ctx, 2*relayPollBound, ids))
		requirePublished(ctx, t, p, relayPollBound)
		assertDeliveredOnce(ctx, t, p, ids)
	})
}

// TestOutboxRelayZombie covers a leader that is alive but no longer leads.
func TestOutboxRelayZombie(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	// A short idle-in-transaction limit ends the paused leader's open pass
	// sooner, and a long lock timeout keeps a pass waiting at the fence.
	s := startRelayStack(t, map[string]string{"DB_IDLE_IN_TRANSACTION_TIMEOUT": "10s", "DB_LOCK_TIMEOUT": "25s"})

	t.Run("EVT-047 a leader paused past its lock loses it, and its open pass writes nothing", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		runs := relayRunIDs(3)
		gate := s.holdAt(ctx, t, RelayAfterDeliveryRows(runs[2]))
		ids := publishRuns(ctx, t, p, runs...)
		_, err := gate.WaitHeld(ctx)
		require.NoError(t, err)
		old, err := s.RelayLeader(ctx)
		require.NoError(t, err)

		require.NoError(t, s.a.Pause())
		t.Cleanup(func() { assert.NoError(t, s.a.Resume()) })
		require.NoError(t, gate.Release(ctx))

		took := requirePublished(ctx, t, p, RelayFailoverBound)
		t.Logf("the follower published %s after the leader paused", took.Round(time.Millisecond))
		leader, err := s.RelayLeader(ctx)
		require.NoError(t, err)
		assert.NotZero(t, leader.PID)
		assert.NotEqual(t, old.PID, leader.PID, "the paused relay kept the lock")
		assertDeliveredOnce(ctx, t, p, ids)

		require.NoError(t, s.a.Resume())
		later := publishRuns(ctx, t, p, uuid.NewString())
		requirePublished(ctx, t, p, relayPollBound)
		// Longer than a poll, so the resumed relay has acted on its old pass.
		require.NoError(t, sleepCtx(ctx, relayPollBound))
		all := append(slices.Clone(ids), later...)
		assertDeliveredOnce(ctx, t, p, all)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, all))
		assert.Equal(t, all, p.Feed.Seen())
		assert.True(t, s.a.Running(), "the resumed relay exited")
	})

	t.Run("EVT-047 a relay whose fence is stale writes nothing", func(t *testing.T) {
		require.NoError(t, s.b.Kill())
		require.NoError(t, s.ElectRelay(ctx, s.a))
		p, err := s.NewRelayProject(ctx)
		require.NoError(t, err)
		old, err := s.RelayLeader(ctx)
		require.NoError(t, err)
		successor, err := s.LockRelayFence(ctx)
		require.NoError(t, err)
		t.Cleanup(successor.Close)

		ids := publishRuns(ctx, t, p, relayRunIDs(3)...)
		require.NoError(t, s.WaitRelayAtFence(ctx))
		require.NoError(t, s.a.Pause())
		t.Cleanup(func() { assert.NoError(t, s.a.Resume()) })
		require.NoError(t, successor.TakeOver(ctx, s.Stack, old))
		logged := s.a.LogTail()
		require.NoError(t, s.a.Resume())

		require.Eventually(t, func() bool { return LogsStaleFenceBesides(s.a, logged) },
			2*relayPollBound, 100*time.Millisecond, "the pass did not report the stale fence")
		require.NoError(t, sleepCtx(ctx, relayPollBound))
		assertNothingCommitted(ctx, t, p, len(ids))
		assert.Empty(t, p.Feed.Updates())

		// Without the successor's lock the relay leads again and publishes.
		successor.Close()
		requirePublished(ctx, t, p, 2*relayPollBound)
		assertDeliveredOnce(ctx, t, p, ids)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids))
		assert.Equal(t, ids, p.Feed.Seen())
		assert.Len(t, p.Feed.Updates(), len(ids))
	})
}

// TestOutboxRelayDatabaseRestart closes every database connection while a pass
// is in its transaction.
func TestOutboxRelayDatabaseRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s := startRelayStack(t, nil)

	t.Run("EVT-049 a database restart during a pass loses no event and repeats no delivery row", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		runs := relayRunIDs(10)
		gate := s.holdAt(ctx, t, RelayAfterDeliveryRows(runs[9]))
		ids := publishRuns(ctx, t, p, runs...)
		_, err := gate.WaitHeld(ctx)
		require.NoError(t, err)

		outage, err := s.DatabaseOutage(ctx, 5*time.Second)
		require.NoError(t, err)
		t.Logf("database down %s, %d connections closed", outage.Down.Round(time.Millisecond), outage.Terminated)
		// The gate is still closed, so the retried pass cannot have committed.
		assertNothingCommitted(ctx, t, p, len(ids))
		require.NoError(t, gate.Release(ctx))

		requirePublished(ctx, t, p, RelayFailoverBound)
		assertDeliveredOnce(ctx, t, p, ids)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids))
		assert.Equal(t, ids, p.Feed.Seen())
		assert.True(t, s.a.Running())
		assert.True(t, s.b.Running())
	})
}

// TestOutboxRelayRedisOutage cuts every process off from Redis for two minutes.
// Live updates are best effort, so the outage must not hold back a run, the
// durable sinks, or a handover.
func TestOutboxRelayRedisOutage(t *testing.T) {
	const (
		outage = 2 * time.Minute
		// every is how often a batch is published and a run triggered.
		every = 10 * time.Second
		// bound is how long a batch or a run may take while Redis is down.
		bound = 20 * time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(7*time.Minute))
	defer cancel()
	s := startRelayStack(t, nil)
	proxy, err := s.ProxyRedis(ctx)
	require.NoError(t, err)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "redis-outage"})
	require.NoError(t, err)

	t.Run("DUR-067 EVT-048 runs finish, delivery rows are written and leadership moves while Redis is down for two minutes", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		ids := publishRuns(ctx, t, p, relayRunIDs(3)...)
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, ids))

		down := time.Now()
		proxy.Failover(outage)
		var slowestRun, slowestPublish time.Duration
		var killed bool
		rounds := 0
		for next := down; next.Before(down.Add(outage - bound)); next = next.Add(every) {
			require.NoError(t, waitUntil(ctx, next))
			if !killed && time.Since(down) >= outage/2 {
				_, err := s.KillRelayLeader(ctx, s.a)
				require.NoError(t, err)
				killed = true
			}
			rounds++
			ids = append(ids, publishRuns(ctx, t, p, relayRunIDs(5)...)...)
			slowestPublish = max(slowestPublish, requirePublished(ctx, t, p, bound))

			started := time.Now()
			runCtx, stop := context.WithTimeout(ctx, bound)
			status, err := func() (domain.RunStateName, error) {
				runID, err := s.TriggerRun(runCtx, jobID, fmt.Sprintf("redis-down-%d", rounds))
				if err != nil {
					return "", err
				}
				return s.WaitRunStatus(runCtx, runID, isTerminal)
			}()
			stop()
			require.NoError(t, err, "run %d, %s into the outage", rounds, time.Since(down).Round(time.Second))
			require.Equal(t, domain.RunStateCompleted, status, "run %d", rounds)
			slowestRun = max(slowestRun, time.Since(started))
		}
		require.True(t, killed, "the relay leader was never killed")
		require.Less(t, time.Since(down), outage, "the checks must finish before Redis returns")
		assertDeliveredOnce(ctx, t, p, ids)
		_, refused := proxy.Stats()
		require.Positive(t, refused, "nothing tried Redis while it was down")

		require.NoError(t, sleepCtx(ctx, time.Until(down.Add(outage))))
		back := time.Now()
		after := publishRuns(ctx, t, p, uuid.NewString())
		require.NoError(t, p.Feed.Wait(ctx, 10*time.Second, after), "live updates did not resume")
		t.Logf("%d runs and %d events during %s without redis: slowest run %s, slowest publish %s, %d refused connections, live again %s after it returned",
			rounds, len(ids), outage, slowestRun.Round(time.Millisecond), slowestPublish.Round(time.Millisecond), refused, time.Since(back).Round(time.Millisecond))
	})
}

// TestOutboxProducerKill kills the process that writes the change an event
// announces, on both sides of its commit.
func TestOutboxProducerKill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s := Start(t, Config{
		Processes: []ProcessSpec{{Name: "api", Mode: ModeAPI}, {Name: "relay", Mode: ModeEngine}},
		Endpoint:  EndpointConfig{Dedupe: true},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "outbox-producer"})
	require.NoError(t, err)
	feed, err := s.WatchRuns(ctx, s.ProjectID())
	require.NoError(t, err)
	api := s.Process("api")

	runEvents := func(t *testing.T) []string {
		t.Helper()
		rows, err := s.DB.Query(ctx, `SELECT id::text FROM event_outbox WHERE project_id = $1 AND aggregate_type = 'run' ORDER BY seq`, s.ProjectID())
		require.NoError(t, err)
		defer rows.Close()
		var ids []string
		for rows.Next() {
			var id string
			require.NoError(t, rows.Scan(&id))
			ids = append(ids, id)
		}
		require.NoError(t, rows.Err())
		return ids
	}
	killAPIAt := func(t *testing.T, point crashpoint.Point, key string) {
		t.Helper()
		api.SetEnv(crashpoint.EnvVar, string(point))
		require.NoError(t, api.Restart(ctx))
		api.UnsetEnv(crashpoint.EnvVar)
		res, err := s.TriggerOnce(ctx, jobID, key)
		require.Error(t, err, "the API answered %+v instead of dying", res)
		wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
		defer wcancel()
		require.NoError(t, waitExit(wctx, api))
		require.True(t, api.SelfKilled())
	}

	t.Run("EVT-043 a producer killed before its commit leaves no run and no event", func(t *testing.T) {
		killAPIAt(t, crashpoint.QueueBeforeEnqueueCommit, "producer-before-commit")
		require.NoError(t, api.Start(ctx))
		// Longer than a poll, so anything committed would have been published.
		require.NoError(t, sleepCtx(ctx, relayPollBound))

		runs, err := s.JobRuns(ctx, jobID)
		require.NoError(t, err)
		assert.Empty(t, runs)
		assert.Empty(t, runEvents(t))
		assert.Empty(t, feed.Updates())
	})

	t.Run("EVT-044 a producer killed after its commit loses no event", func(t *testing.T) {
		killAPIAt(t, crashpoint.APIAfterIdempotencyCommit, "producer-after-commit")
		runs, err := s.JobRuns(ctx, jobID)
		require.NoError(t, err)
		require.Len(t, runs, 1)

		// The API stays down: publishing needs nothing from the producer.
		status, err := s.WaitRunStatus(ctx, runs[0].ID, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, status)
		ids := runEvents(t)
		require.NotEmpty(t, ids)
		require.NoError(t, feed.Wait(ctx, 2*relayPollBound, ids))
		assert.Equal(t, ids, feed.Seen())
		require.NoError(t, api.Start(ctx))
	})
}

// TestOutboxRelayRunOrderUnderKills kills whichever relay leads, again and
// again, while real runs execute.
func TestOutboxRelayRunOrderUnderKills(t *testing.T) {
	kills := KillsFromEnv(t, 8)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(time.Duration(kills)*10*time.Second+10*time.Minute))
	defer cancel()
	s := startRelayStack(t, nil)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "outbox-order"})
	require.NoError(t, err)
	p, err := s.RelayProjectFor(ctx, s.ProjectID())
	require.NoError(t, err)
	require.NoError(t, s.ElectRelay(ctx, s.a, s.b))

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 10, KeyPrefix: "outbox-order"})
	leader, follower := s.a, s.b
	for range kills {
		gap := 200*time.Millisecond + rand.N(1300*time.Millisecond)
		require.NoError(t, sleepCtx(ctx, gap))
		_, err := s.KillRelayLeader(ctx, leader)
		require.NoError(t, err)
		require.NoError(t, leader.Start(ctx))
		leader, follower = follower, leader
	}
	accepted, failed := load.Stop()
	require.NotEmpty(t, accepted)
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound, AllowAnyTerminal())
	require.NoError(t, err)
	requirePublished(ctx, t, p, RelayFailoverBound)
	t.Logf("%d leader kills, %d triggers failed: %s", kills, len(failed), rep)

	rows, err := s.DB.Query(ctx, `
		SELECT id::text, aggregate_id, topic, payload->>'state'
		FROM event_outbox WHERE project_id = $1 AND aggregate_type = 'run' ORDER BY seq`, p.ID)
	require.NoError(t, err)
	defer rows.Close()
	var (
		all     []string
		perRun  = map[string][]string{}
		audited []string
		done    []string
	)
	for rows.Next() {
		var e struct{ ID, RunID, Topic, State string }
		require.NoError(t, rows.Scan(&e.ID, &e.RunID, &e.Topic, &e.State))
		all = append(all, e.ID)
		perRun[e.RunID] = append(perRun[e.RunID], e.ID)
		final := domain.RunStateName(e.State).IsFinal()
		if e.Topic == "run.created" || final {
			audited = append(audited, e.ID)
		}
		if e.Topic != "run.created" && domain.RunStateName(e.State) == domain.RunStateCompleted {
			done = append(done, e.RunID)
		}
	}
	require.NoError(t, rows.Err())
	require.NotEmpty(t, done)
	slices.Sort(done)
	done = slices.Compact(done)

	t.Run("DUR-063 every event of every run reaches each sink despite leader kills", func(t *testing.T) {
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, all))
		sinks, err := p.Sinks(ctx)
		require.NoError(t, err)
		assert.Subset(t, sinks.Audits, audited, "a created or finished run has no audit entry")

		var delivered []string
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT ARRAY(SELECT run_id::text FROM webhook_deliveries
				WHERE project_id = $1 AND subscription_id = $2 AND payload->>'type' = 'run.completed')`,
			p.ID, p.SubscriptionID).Scan(&delivered))
		assert.ElementsMatch(t, done, delivered, "one webhook delivery per completed run")
	})

	t.Run("DUR-064 the events of each run arrive in order across failovers", func(t *testing.T) {
		require.NoError(t, p.Feed.Wait(ctx, relayPollBound, all))
		arrived := map[string][]string{}
		runOf := map[string]string{}
		for runID, ids := range perRun {
			for _, id := range ids {
				runOf[id] = runID
			}
		}
		for _, id := range p.Feed.Seen() {
			if runID, ok := runOf[id]; ok {
				arrived[runID] = append(arrived[runID], id)
			}
		}
		for runID, ids := range perRun {
			assert.Equal(t, ids, arrived[runID], "run %s", runID)
		}
	})
}

// TestOutboxRelayDashboardLatency measures commit to live update at a steady
// rate while the leading relay dies. The run before the kill is longer than the
// time the database keeps a quiet leader session, so it also shows that a busy
// leader keeps its leadership.
func TestOutboxRelayDashboardLatency(t *testing.T) {
	const (
		beforeKill = 40 * time.Second
		afterKill  = 15 * time.Second
		// inFlight covers events committed just before the kill that the dying
		// leader had not published.
		inFlight = 500 * time.Millisecond
	)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s := startRelayStack(t, nil)

	t.Run("DUR-066 write to dashboard p99 stays under 1 s when the leading relay dies", func(t *testing.T) {
		p := s.leaderA(ctx, t)
		first, err := s.RelayLeader(ctx)
		require.NoError(t, err)
		stream := p.StartStream(ctx, 50*time.Millisecond)

		require.NoError(t, sleepCtx(ctx, beforeKill))
		leader, err := s.RelayLeader(ctx)
		require.NoError(t, err)
		assert.Equal(t, first, leader, "a busy leader lost its session")

		killed := time.Now()
		require.NoError(t, s.a.Kill())
		require.NoError(t, sleepCtx(ctx, afterKill))
		committed, err := stream.Stop()
		require.NoError(t, err)
		ids := make([]string, 0, len(committed))
		for id := range committed {
			ids = append(ids, id)
		}
		require.NoError(t, p.Feed.Wait(ctx, RelayFailoverBound, ids))
		requirePublished(ctx, t, p, relayPollBound)
		arrived := p.Feed.FirstArrivals()

		// The successor is publishing from the first arrival of an event
		// committed after the kill.
		var recovered time.Time
		for id, at := range committed {
			if at.After(killed) && (recovered.IsZero() || arrived[id].Before(recovered)) {
				recovered = arrived[id]
			}
		}
		require.False(t, recovered.IsZero(), "nothing was committed after the kill")
		gap := recovered.Sub(killed)
		var steady []time.Duration
		for id, at := range committed {
			if at.After(killed.Add(-inFlight)) && !at.After(recovered) {
				continue
			}
			steady = append(steady, max(arrived[id].Sub(at), 0))
		}
		require.NotEmpty(t, steady)
		t.Logf("failover gap %s; outside it %d events, p50 %s p99 %s max %s", gap.Round(time.Millisecond), len(steady),
			Percentile(steady, 50).Round(time.Millisecond), Percentile(steady, 99).Round(time.Millisecond), Percentile(steady, 100).Round(time.Millisecond))
		assert.Less(t, gap, RelayFailoverBound)
		assert.Less(t, Percentile(steady, 99), relayDashboardBound)
	})
}
