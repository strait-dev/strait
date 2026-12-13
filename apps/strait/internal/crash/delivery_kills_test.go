//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

const (
	// defaultDeliveryKills is the kill count when STRAIT_CRASH_KILLS is unset. Two
	// workers armed with four points each need eight kill point self-kills to fire
	// every point once; the rest are the random kills and the kills that arm a point.
	defaultDeliveryKills = 24

	// defaultLogDrainKills is the kill count of the log drain test: four
	// self-kills, two after the claim and two after the send, and the four
	// SIGKILLs that arm both workers with each of the two points. Two kills in a
	// row after the send make sure one lands after a batch the endpoint took.
	defaultLogDrainKills = 8

	// drainClaimBound is how long the armed workers may take to reach a point:
	// the lease the last dead node left on the drain, and a margin.
	drainClaimBound = deliveryLease + 3*time.Minute

	// deliveryLease is how long a claimed delivery, notification, or log drain
	// batch stays leased to a node that died with it.
	deliveryLease = 2 * time.Minute

	// deliverySettleBound is how long every delivery may take to arrive after the
	// last kill: one lease for the rows the last dead node held, one more for the
	// relay to fail over and for the claim passes to come round.
	deliverySettleBound = 2*deliveryLease + 3*time.Minute

	// staleLeaseBound is how long a row may keep a lease that has expired before
	// some node claims it again. The claim loops run every few seconds, so a
	// larger gap means no node looked at the row.
	staleLeaseBound = time.Minute
)

// deliveryWorkerPoints are the kill points of the webhook and notification
// paths, armed in each worker one at a time: after the claim and after the send.
var deliveryWorkerPoints = []crashpoint.Point{
	crashpoint.WebhookAfterClaim,
	crashpoint.WebhookAfterSend,
	crashpoint.NotificationAfterClaim,
	crashpoint.NotificationAfterSend,
}

// logDrainWorkerPoints are the kill points of the log drain path.
var logDrainWorkerPoints = []crashpoint.Point{
	crashpoint.LogDrainAfterClaim,
	crashpoint.LogDrainAfterSend,
}

func workerPoints(points []crashpoint.Point) map[string][]crashpoint.Point {
	return map[string][]crashpoint.Point{"worker-1": points, "worker-2": points}
}

// leaseWatch samples the leases that have expired without their holder settling
// the work, and keeps how long the longest one waited for a claim to take it over.
type leaseWatch struct {
	mu     sync.Mutex
	max    map[string]time.Duration
	stuck  map[string]time.Duration
	cancel context.CancelFunc
	done   chan struct{}
}

// Each query names the leases that expired with their work unsettled, one entry
// per row and claim, so a new claim of the same row is a new entry.
const (
	expiredDeliveryLeases = `
		SELECT 'webhook:' || id::text || ':' || claim_token
		FROM webhook_deliveries
		WHERE project_id = $1 AND delivered_at IS NULL AND claim_token IS NOT NULL AND lease_expires_at < now()
		UNION ALL
		SELECT 'notification:' || id::text || ':' || claim_token
		FROM notification_deliveries
		WHERE project_id = $1 AND delivered_at IS NULL AND claim_token IS NOT NULL AND lease_expires_at < now()`

	expiredDrainLeases = `
		SELECT 'drain:' || drain_id::text || ':' || lease_owner::text
		FROM log_drain_cursors
		WHERE project_id = $1 AND lease_owner IS NOT NULL AND lease_until < now()`
)

func startLeaseWatch(ctx context.Context, s *Stack, query string) *leaseWatch {
	wctx, cancel := context.WithCancel(ctx)
	w := &leaseWatch{max: map[string]time.Duration{}, stuck: map[string]time.Duration{}, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		firstSeen := map[string]time.Time{}
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-tick.C:
			}
			rows, err := s.DB.Query(wctx, query, s.ProjectID())
			if err != nil {
				continue
			}
			now := time.Now()
			seen := map[string]bool{}
			for rows.Next() {
				var key string
				if rows.Scan(&key) == nil {
					seen[key] = true
				}
			}
			rows.Close()
			w.mu.Lock()
			for key := range seen {
				if _, ok := firstSeen[key]; !ok {
					firstSeen[key] = now
				}
				w.stuck[key] = now.Sub(firstSeen[key])
			}
			for key, at := range firstSeen {
				if !seen[key] {
					w.max[key] = now.Sub(at)
					delete(firstSeen, key)
					delete(w.stuck, key)
				}
			}
			w.mu.Unlock()
		}
	}()
	return w
}

// stop ends the watch and returns the longest wait of a lease that a claim took
// over, with the leases still expired and unsettled at the end and how long each
// was.
func (w *leaseWatch) stop() (longest time.Duration, which string, unsettled map[string]time.Duration) {
	w.cancel()
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	for key, d := range w.max {
		if d > longest {
			longest, which = d, key
		}
	}
	return longest, which, w.stuck
}

// deliveryRow is one delivery row of the project.
type deliveryRow struct {
	ID        string
	Delivered bool
}

func (s *Stack) deliveryRows(ctx context.Context, table, column, target string) ([]deliveryRow, error) {
	rows, err := s.DB.Query(ctx, fmt.Sprintf(`
		SELECT id::text, delivered_at IS NOT NULL
		FROM %s WHERE project_id = $1 AND %s = $2 ORDER BY id`, table, column), s.ProjectID(), target)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", table, err)
	}
	defer rows.Close()
	var out []deliveryRow
	for rows.Next() {
		var r deliveryRow
		if err := rows.Scan(&r.ID, &r.Delivered); err != nil {
			return nil, fmt.Errorf("scan %s: %w", table, err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// hitCounts counts the requests of a sink by key.
func hitCounts(hits []SinkHit) map[string]int {
	out := map[string]int{}
	for _, h := range hits {
		out[h.Key]++
	}
	return out
}

// deliveryState is what the rows say at one moment.
type deliveryState struct {
	Webhooks, Notifications []deliveryRow
	Undelivered             int
}

func (s *Stack) readDeliveryState(ctx context.Context, targets DeliveryTargets) (deliveryState, error) {
	var st deliveryState
	var err error
	if st.Webhooks, err = s.deliveryRows(ctx, "webhook_deliveries", "subscription_id", targets.SubscriptionID); err != nil {
		return st, err
	}
	if st.Notifications, err = s.deliveryRows(ctx, "notification_deliveries", "channel_id", targets.ChannelID); err != nil {
		return st, err
	}
	for _, r := range st.Webhooks {
		if !r.Delivered {
			st.Undelivered++
		}
	}
	for _, r := range st.Notifications {
		if !r.Delivered {
			st.Undelivered++
		}
	}
	return st, nil
}

// requireKillPoints asserts that the loop ended where the plan said and that
// every point fired.
func requireKillPoints(t *testing.T, s *Stack, stats KillStats, kills int, points []crashpoint.Point) {
	t.Helper()
	assert.Equal(t, kills, stats.Total, stats.String())
	assert.Zero(t, stats.Unexpected, "processes exited without a kill: %s", stats)
	names := make([]string, 0, len(s.Processes()))
	for _, p := range s.Processes() {
		names = append(names, p.Name())
	}
	want := map[crashpoint.Point]int{}
	for _, k := range killSchedule(names, workerPoints(points), 0, stats.Crashpoint) {
		want[k.Point]++
	}
	require.NotEmpty(t, want)
	for point, n := range want {
		assert.GreaterOrEqual(t, stats.ByPoint[point], n, "kill point %s fired %d times, the schedule holds %d: %s", point, stats.ByPoint[point], n, stats)
	}
	for _, point := range points {
		assert.Positive(t, stats.ByPoint[point], "kill point %s never fired: %s", point, stats)
	}
}

// TestDeliveryKills kills a node in the middle of a webhook delivery and of a
// notification delivery, again and again, under a steady load of runs. Each
// completion makes one webhook delivery and one notification delivery. Each
// worker is armed with a kill point after the claim and after the send of both
// paths, so a node dies holding a claim it has not sent, and a claim it has sent
// but not settled.
func TestDeliveryKills(t *testing.T) {
	kills := KillsFromEnv(t, defaultDeliveryKills)
	seed := SeedFromEnv(t, defaultCrashSeed)
	ctx, cancel := context.WithTimeout(context.Background(),
		testTimeout(time.Duration(kills)*deliveryLease+deliverySettleBound+10*time.Minute))
	defer cancel()

	s := Start(t, Config{
		Processes: DefaultProcesses(),
		Endpoint:  EndpointConfig{Dedupe: true, MaxLatency: 50 * time.Millisecond},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "delivery-kills"})
	require.NoError(t, err)
	sinks := s.NewDeliverySinks()
	targets, err := s.AddDeliveryTargets(ctx, sinks)
	require.NoError(t, err)
	watch := startLeaseWatch(ctx, s, expiredDeliveryLeases)

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 20})
	stats, killErr := RunScheduledKills(ctx, ScheduledKillPlan{
		Kills: kills, Targets: s.Processes(), Points: workerPoints(deliveryWorkerPoints), Seed: seed,
		// The next point of a path waits out the lease the dead node left on its rows.
		PointTimeout: 2*deliveryLease + time.Minute,
	})
	accepted, failed := load.Stop()
	require.NoError(t, killErr, "seed %d: %s", seed, stats)

	rep, err := s.WaitFinished(ctx, accepted, recoveryBound, AllowAnyTerminal())
	require.NoError(t, err)
	t.Logf("seed %d kill loop: %s", seed, stats)
	t.Logf("runs: %s", rep)
	for _, p := range s.Processes() {
		t.Logf("process %s: %d starts, kill point hits %v", p.Name(), p.Starts(), p.CrashpointHits())
	}
	if len(failed) > 0 {
		t.Logf("%d trigger keys never got a run ID", len(failed))
	}

	state, _, err := pollUntil(ctx, deliverySettleBound,
		func(ctx context.Context) (deliveryState, error) { return s.readDeliveryState(ctx, targets) },
		func(st deliveryState) bool {
			return len(st.Webhooks) > 0 && len(st.Notifications) > 0 && st.Undelivered == 0
		})
	require.NoError(t, err)
	longest, which, unsettled := watch.stop()
	t.Logf("deliveries: %d webhooks, %d notifications, undelivered %d; longest expired lease %s (%s)",
		len(state.Webhooks), len(state.Notifications), state.Undelivered, longest.Round(time.Second), which)

	t.Run("DUR-068 the kill loop saw only the kills it caused and fired every delivery point", func(t *testing.T) {
		requireKillPoints(t, s, stats, kills, deliveryWorkerPoints)
	})

	t.Run("DUR-068 every completed run has a webhook delivery and every delivery reached the customer", func(t *testing.T) {
		var completed []string
		runs, err := s.Runs(ctx)
		require.NoError(t, err)
		for _, r := range runs {
			if r.Status == domain.RunStateCompleted {
				completed = append(completed, r.ID)
			}
		}
		require.NotEmpty(t, completed, "no run completed")
		var deliveredFor []string
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT ARRAY(SELECT run_id::text FROM webhook_deliveries
				WHERE project_id = $1 AND subscription_id = $2 AND payload->>'type' = 'run.completed')`,
			s.ProjectID(), targets.SubscriptionID).Scan(&deliveredFor))
		assert.ElementsMatch(t, completed, deliveredFor, "one webhook delivery per completed run")

		hits := hitCounts(sinks.Hits(SinkWebhook))
		known := map[string]bool{}
		for _, row := range state.Webhooks {
			known[row.ID] = true
			assert.True(t, row.Delivered, "webhook delivery %s was never delivered", row.ID)
			assert.GreaterOrEqual(t, hits[row.ID], 1, "webhook delivery %s never reached the customer: a gap", row.ID)
		}
		for id := range hits {
			assert.True(t, known[id], "the customer got delivery %s, which has no row", id)
		}
	})

	t.Run("DUR-068 a webhook delivery killed mid-send arrives again with the same delivery id, at most once per kill", func(t *testing.T) {
		assertRepeatBound(t, "webhook", hitCounts(sinks.Hits(SinkWebhook)), stats.Total)
	})

	t.Run("DUR-068 every notification delivery reached the customer, repeated at most once per kill", func(t *testing.T) {
		hits := hitCounts(sinks.Hits(SinkNotification))
		known := map[string]bool{}
		for _, row := range state.Notifications {
			known[row.ID] = true
			assert.True(t, row.Delivered, "notification delivery %s was never delivered", row.ID)
			assert.GreaterOrEqual(t, hits[row.ID], 1, "notification delivery %s never reached the customer: a gap", row.ID)
		}
		for id := range hits {
			assert.True(t, known[id], "the customer got notification %s, which has no row", id)
		}
		assertRepeatBound(t, "notification", hits, stats.Total)
	})

	t.Run("DUR-068 no lease stays expired and unclaimed, and no delivery is left behind", func(t *testing.T) {
		assert.Less(t, longest, staleLeaseBound, "a lease waited %s after it expired before a claim took the row (%s)", longest, which)
		for key, d := range unsettled {
			assert.Less(t, d, staleLeaseBound, "lease %s was expired and unclaimed at the end for %s", key, d)
		}
		assert.Zero(t, state.Undelivered, "deliveries are left undelivered")
	})
}

// drainCursor is the state of one log drain's cursor.
type drainCursor struct {
	LastSeq, FedSeq, BatchUpTo int64
	Owner                      string
	Failures                   int
}

func (s *Stack) drainCursor(ctx context.Context, drainID string) (drainCursor, error) {
	var c drainCursor
	err := s.DB.QueryRow(ctx, `
		SELECT last_seq, fed_seq, COALESCE(batch_upto, 0), COALESCE(lease_owner::text, ''), failures
		FROM log_drain_cursors WHERE project_id = $1 AND drain_id = $2`, s.ProjectID(), drainID).
		Scan(&c.LastSeq, &c.FedSeq, &c.BatchUpTo, &c.Owner, &c.Failures)
	if err != nil {
		return c, fmt.Errorf("read the log drain cursor: %w", err)
	}
	return c, nil
}

// drainState is the log drain's cursor beside what its endpoint still lacks.
type drainState struct {
	Cursor drainCursor
	// Missing are the events of the project's runs that no accepted request
	// carried, and Unknown the ones a request carried that the project has not.
	Missing, Unknown []string
	Events           int
}

func (s *Stack) readDrainState(ctx context.Context, drainID string, sinks *DeliverySinks) (drainState, error) {
	var st drainState
	var events []string
	if err := s.DB.QueryRow(ctx, `
		SELECT ARRAY(SELECT e.id::text FROM run_events e JOIN runs r ON r.id = e.run_id WHERE r.project_id = $1)`,
		s.ProjectID()).Scan(&events); err != nil {
		return st, fmt.Errorf("read run events: %w", err)
	}
	var err error
	if st.Cursor, err = s.drainCursor(ctx, drainID); err != nil {
		return st, err
	}
	st.Events = len(events)
	carried, accepted := map[string]bool{}, map[string]bool{}
	for _, hit := range sinks.Hits(SinkDrain) {
		for _, id := range hit.Items {
			carried[id] = true
			accepted[id] = accepted[id] || !hit.Refused
		}
	}
	for _, id := range events {
		if !accepted[id] {
			st.Missing = append(st.Missing, id)
		}
		delete(carried, id)
	}
	st.Unknown = slices.Collect(maps.Keys(carried))
	return st, nil
}

// TestLogDrainKills kills a node holding a log drain batch, after the claim and
// after the send, under a steady load of runs. Both workers are armed with the
// same point at once: which of them takes a due drain is a race that the one
// restarted last mostly loses, so a point armed in one worker alone may never
// fire while the drain's backoff grows. The endpoint refuses the first send of
// every tenth batch, so live workers also have to record failed sends while the
// drain catches up.
func TestLogDrainKills(t *testing.T) {
	kills := KillsFromEnv(t, defaultLogDrainKills)
	seed := SeedFromEnv(t, defaultCrashSeed)
	ctx, cancel := context.WithTimeout(context.Background(),
		testTimeout(time.Duration(kills)*drainClaimBound+recoveryBound+deliverySettleBound+10*time.Minute))
	defer cancel()

	s := Start(t, Config{
		Processes: DefaultProcesses(),
		Env:       map[string]string{"LOG_DRAIN_ALLOWED_PRIVATE_HOSTS": "127.0.0.1"},
		Endpoint:  EndpointConfig{Dedupe: true, MaxLatency: 50 * time.Millisecond},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "log-drain-kills"})
	require.NoError(t, err)
	sinks := s.NewDeliverySinks()
	drainID, err := s.AddLogDrain(ctx, sinks)
	require.NoError(t, err)
	watch := startLeaseWatch(ctx, s, expiredDrainLeases)
	workers := []*Process{s.Process("worker-1"), s.Process("worker-2")}

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 20})
	stats, killErr := RunSharedKills(ctx, SharedKillPlan{
		Kills: kills, Targets: workers, Points: logDrainWorkerPoints, BlockLen: len(workers),
		Seed: seed, PointTimeout: drainClaimBound,
	})
	accepted, _ := load.Stop()
	require.NoError(t, killErr, "seed %d: %s", seed, stats)

	rep, err := s.WaitFinished(ctx, accepted, recoveryBound, AllowAnyTerminal())
	require.NoError(t, err)
	t.Logf("seed %d kill loop: %s", seed, stats)
	t.Logf("runs: %s", rep)

	state, took, err := pollUntil(ctx, deliverySettleBound,
		func(ctx context.Context) (drainState, error) { return s.readDrainState(ctx, drainID, sinks) },
		func(st drainState) bool {
			return st.Events > 0 && len(st.Missing) == 0 && st.Cursor.Owner == "" && st.Cursor.LastSeq >= st.Cursor.FedSeq
		})
	longest, which, unsettled := watch.stop()
	require.NoError(t, err)
	hits := sinks.Hits(SinkDrain)
	t.Logf("drain: %d events in %d requests, waited %s to catch up; cursor %+v; longest expired lease %s (%s)",
		state.Events, len(hits), took.Round(time.Second), state.Cursor, longest.Round(time.Second), which)

	t.Run("DUR-338 the kill loop saw only the kills it caused and fired both log drain points", func(t *testing.T) {
		assert.Equal(t, kills, stats.Total, stats.String())
		assert.Zero(t, stats.Unexpected, "processes exited without a kill: %s", stats)
		for _, point := range logDrainWorkerPoints {
			assert.GreaterOrEqual(t, stats.ByPoint[point], len(workers), "kill point %s: %s", point, stats)
		}
	})

	t.Run("DUR-338 every run event reaches the drain in a request it accepted, whatever node was killed", func(t *testing.T) {
		assert.Empty(t, state.Missing[:min(len(state.Missing), 5)],
			"%d of %d events never delivered, cursor %+v", len(state.Missing), state.Events, state.Cursor)
		assert.Empty(t, state.Unknown[:min(len(state.Unknown), 5)],
			"the endpoint got %d events the project does not have", len(state.Unknown))
		refused := lo.Uniq(lo.FilterMap(hits, func(h SinkHit, _ int) (string, bool) { return h.Key, h.Refused }))
		assert.Greater(t, len(refused), 1, "too few sends failed to show that a live worker keeps a failed batch")
		assert.Equal(t, state.Cursor.FedSeq, state.Cursor.LastSeq, "the cursor is not at the head of its feed")
	})

	t.Run("DUR-339 a batch resent after a kill is the same batch under the same Idempotency-Key", func(t *testing.T) {
		keys := map[string]string{}
		acceptances := map[string]int{}
		for _, hit := range hits {
			if !hit.Refused {
				acceptances[hit.Key]++
			}
			for _, id := range hit.Items {
				if key, seen := keys[id]; seen {
					require.Equal(t, key, hit.Key, "event %s travelled under two keys", id)
				}
				keys[id] = hit.Key
			}
		}
		repeated := 0
		for key, n := range acceptances {
			assert.LessOrEqual(t, n, 1+kills, "batch %s was accepted %d times with %d kills", key, n, kills)
			if n > 1 {
				repeated++
			}
		}
		t.Logf("drain: %d batches accepted, %d of them more than once", len(acceptances), repeated)
		assert.Positive(t, repeated, "no batch was accepted twice, so no kill landed between a send and its record")
	})

	t.Run("DUR-340 a log drain lease left by a dead node is taken over, not held", func(t *testing.T) {
		assert.Less(t, longest, staleLeaseBound, "a lease waited %s after it expired before a claim took the drain (%s)", longest, which)
		for key, d := range unsettled {
			assert.Less(t, d, staleLeaseBound, "lease %s was expired and unclaimed at the end for %s", key, d)
		}
	})
}

// assertRepeatBound checks that a sink saw every key at least once and no key
// more often than one send plus one repeat for each kill: a kill cuts a node
// between the send and its record once, and the lease of the dead node ends
// before the next node claims the row.
func assertRepeatBound(t *testing.T, sink string, counts map[string]int, kills int) {
	t.Helper()
	require.NotEmpty(t, counts, "the %s sink received nothing", sink)
	repeated, most := 0, 0
	for key, n := range counts {
		assert.LessOrEqual(t, n, 1+kills, "%s %s arrived %d times with %d kills", sink, key, n, kills)
		if n > 1 {
			repeated++
		}
		most = max(most, n)
	}
	t.Logf("%s: %d keys, %d repeated, most requests for one key %d", sink, len(counts), repeated, most)
	assert.Positive(t, repeated, "no %s key arrived twice, so the repeat path was not exercised", sink)
}
