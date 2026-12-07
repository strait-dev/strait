//go:build crash

package crash

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"strait/internal/domain"

	"github.com/sourcegraph/conc/pool"
)

// scheduleConcurrency bounds the triggers ScheduleRuns keeps in flight. Each
// trigger locks its project row for admission, so more in flight only turns
// into 429 "trigger admission busy" answers.
const scheduleConcurrency = 8

// scheduleRate paces ScheduleRuns under the project enqueue token bucket
// (BACKPRESSURE_DEFAULT_MAX_TOKENS 1,000, refill 500 per second). A trigger
// the bucket throttles answers 429 and leaves its idempotency key locked
// ("currently being processed") for over a minute, so the harness must not
// drain the bucket.
const scheduleRate = 400

// ScheduleRuns triggers one delayed run per key, due at its time, at 400 per
// second with up to 8 in flight. Each trigger sends its key as the idempotency key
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
	p := pool.New().WithContext(ctx).WithCancelOnError().WithFirstError().WithMaxGoroutines(scheduleConcurrency)
	pace := time.NewTicker(time.Second / scheduleRate)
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
	body := map[string]any{"payload": map[string]any{"key": key}, "scheduled_at": at.UTC().Format(time.RFC3339Nano)}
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
		SELECT r.id, COALESCE(r.payload->>'key', ''), rs.status, st.scheduled_at,
		       w.first_wake, COALESCE(w.wakes, 0),
		       (SELECT count(*) FROM job_run_ready_events re WHERE re.run_id = r.id AND re.reason = 'delayed_due'),
		       rs.started_at
		FROM job_runs r
		JOIN job_run_state st ON st.run_id = r.id
		JOIN job_run_read_state rs ON rs.run_id = r.id
		LEFT JOIN LATERAL (
			SELECT min(e.created_at) AS first_wake, count(*) AS wakes
			FROM job_run_lifecycle_events e
			WHERE e.run_id = r.id AND e.from_status = 'scheduled' AND e.to_status = 'queued'
		) w ON true
		WHERE r.project_id = $1 AND st.scheduled_at IS NOT NULL`, s.projectID)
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
