//go:build crash

package crash

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/sourcegraph/conc/pool"

	"strait/internal/domain"
)

// defaultScheduleConcurrency is how many triggers ScheduleRuns keeps in flight.
// Every trigger of the test's one project takes that project's admission lock
// and holds it to its commit, so the triggers run one after the other and more
// in flight only wait. The harness's API process has 14 of its 20 connections
// in its pool, and the gate in front of it lets writes occupy 90 percent of
// them (12 slots); a request that cannot get a slot within
// DB_BACKPRESSURE_MAX_WAIT (75 ms) is answered 429. Measured on 4 vCPU against
// 2,000 triggers sent as fast as they were answered: no 429 up to 12 in
// flight, 2 of 2,000 at 16 (108 with 6 cores busy) and 889 at 32, where the
// line for the slots is longer than it drains in 75 ms. The pace was the same
// at 4 and 8 in flight (3.7 s each; 6.2 s and 4.8 s with 6 cores busy). Four
// in flight leaves the gate a margin of 8 slots for a stalled trigger.
const defaultScheduleConcurrency = 4

// scheduleConcurrencyEnv overrides defaultScheduleConcurrency, to measure the
// API with more triggers in flight.
const scheduleConcurrencyEnv = "STRAIT_CRASH_SCHEDULE_CONCURRENCY"

// scheduleConcurrency is how many triggers ScheduleRuns keeps in flight.
func scheduleConcurrency() int {
	if n, err := strconv.Atoi(os.Getenv(scheduleConcurrencyEnv)); err == nil && n > 0 {
		return n
	}
	return defaultScheduleConcurrency
}

// defaultScheduleRate paces ScheduleRuns under the project enqueue token bucket
// (BACKPRESSURE_DEFAULT_MAX_TOKENS 1,000, refill 500 per second), so the
// harness does not drain it. A trigger the API throttles is sent again with its
// key: a rejected response releases the key in its own transaction.
const defaultScheduleRate = 400

// scheduleRateEnv overrides defaultScheduleRate with a number of triggers a
// second, to measure the API at another pace.
const scheduleRateEnv = "STRAIT_CRASH_SCHEDULE_RATE"

// scheduleRate is the pace of ScheduleRuns, in triggers a second.
func scheduleRate() int {
	if n, err := strconv.Atoi(os.Getenv(scheduleRateEnv)); err == nil && n > 0 {
		return n
	}
	return defaultScheduleRate
}

// ScheduleRuns triggers one delayed run per key, due at its time, at 400 per
// second with up to 4 in flight. Each trigger sends its key as the idempotency key
// and in the payload, and retries with that key across API restarts until
// ctx ends or for a minute, so no key makes two runs. A due time already in the past is
// rejected by the API and fails the call. It returns each key with its run
// ID. It uses the single trigger route: the bulk route answered 500 for
// delayed items on a fresh stack.
func (s *Stack) ScheduleRuns(ctx context.Context, jobID string, due map[string]time.Time) (map[string]string, error) {
	keys := make([]string, 0, len(due))
	for k := range due {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var mu sync.Mutex
	out := make(map[string]string, len(keys))
	p := pool.New().WithContext(ctx).WithCancelOnError().WithFirstError().WithMaxGoroutines(scheduleConcurrency())
	pace := time.NewTicker(time.Second / time.Duration(scheduleRate()))
	defer pace.Stop()
	for _, k := range keys {
		select {
		case <-ctx.Done():
		case <-pace.C:
		}
		p.Go(func(ctx context.Context) error {
			id, err := s.triggerAt(ctx, jobID, k, due[k])
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			out[k] = id
			return nil
		})
	}
	err := p.Wait()
	return out, err
}

func (s *Stack) triggerAt(ctx context.Context, jobID, key string, at time.Time) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	body := map[string]any{bodyPayload: map[string]any{bodyKey: key}, "scheduled_at": at.UTC().Format(time.RFC3339Nano)}
	return s.triggerJob(ctx, jobID, key, body)
}

// TimerWake is one delayed run as the timer tests see it. Times come from
// the database clock.
type TimerWake struct {
	RunID  string
	Key    string
	Status domain.RunStateName
	// DueAt is the run's scheduled_at.
	DueAt time.Time
	// WokeAt is when the first delayed-to-queued promotion committed; zero
	// when the run has not woken.
	WokeAt time.Time
	// Wakes counts delayed-to-queued promotions. A timer that fires once has
	// one.
	Wakes int
	// ReadyEvents counts delayed_due ready events in the PgQue ready log.
	ReadyEvents int
	// StartedAt is when the latest attempt was claimed; zero before a claim.
	StartedAt time.Time
}

// Late is how long after its due time the run woke.
func (w TimerWake) Late() time.Duration { return w.WokeAt.Sub(w.DueAt) }

// TimerWakes reads every delayed run of the stack's project with its due
// time and its promotions.
func (s *Stack) TimerWakes(ctx context.Context) ([]TimerWake, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT r.id, COALESCE(r.payload->>'key', ''), r.state, r.scheduled_at,
		       w.first_wake, COALESCE(w.wakes, 0),
		       -- A delayed run is created at ready generation 1 and activated at 2.
		       (SELECT count(*) FROM strait_pgque_ready_events re WHERE re.run_id = r.id AND re.ready_generation = 2),
		       r.started_at
		FROM runs r
		LEFT JOIN LATERAL (
			SELECT min(e.created_at) AS first_wake, count(*) AS wakes
			FROM run_events e
			WHERE e.run_id = r.id AND e.data->>'from' = 'scheduled' AND e.data->>'to' = 'queued'
		) w ON true
		WHERE r.project_id = $1 AND r.scheduled_at IS NOT NULL`, s.projectID)
	if err != nil {
		return nil, fmt.Errorf("read timer wakes: %w", err)
	}
	defer rows.Close()
	var out []TimerWake
	for rows.Next() {
		var w TimerWake
		var status string
		var woke, started *time.Time
		if err := rows.Scan(&w.RunID, &w.Key, &status, &w.DueAt, &woke, &w.Wakes, &w.ReadyEvents, &started); err != nil {
			return nil, fmt.Errorf("scan timer wake: %w", err)
		}
		w.Status = domain.RunStateName(status)
		if woke != nil {
			w.WokeAt = *woke
		}
		if started != nil {
			w.StartedAt = *started
		}
		out = append(out, w)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read timer wakes: %w", err)
	}
	return out, nil
}

// Percentile returns the nearest-rank p-th percentile (0 < p <= 100) of ds,
// or 0 when ds is empty. It does not change ds.
func Percentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := slices.Clone(ds)
	slices.Sort(sorted)
	rank := int(math.Ceil(float64(len(sorted))*p/100)) - 1
	return sorted[min(max(rank, 0), len(sorted)-1)]
}
