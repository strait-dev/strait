//go:build crash

package crash

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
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

// TimerJobSpec describes a job for the timer, failover, stall, and clock
// tests. Unlike JobSpec it names its endpoint. Failed attempts retry on the
// engine's default policy for job runs, 1 s doubling with jitter: today's
// worker ignores a job's retry_strategy and retry_delays_secs.
type TimerJobSpec struct {
	Name string
	// URL is the endpoint the job calls. The default is the stack's Endpoint.
	URL string
	// MaxAttempts bounds attempts per run. The default is 10.
	MaxAttempts int
	// TimeoutSecs bounds one call. The default is 30.
	TimeoutSecs int
}

// CreateTimerJob creates an HTTP job in the stack's project and returns its
// ID.
func (s *Stack) CreateTimerJob(ctx context.Context, spec TimerJobSpec) (string, error) {
	if spec.URL == "" {
		spec.URL = s.Endpoint.URL()
	}
	if spec.MaxAttempts == 0 {
		spec.MaxAttempts = 10
	}
	if spec.TimeoutSecs == 0 {
		spec.TimeoutSecs = 30
	}
	body := map[string]any{
		"project_id":        s.projectID,
		"name":              spec.Name,
		"slug":              spec.Name,
		"endpoint_url":      spec.URL,
		"max_attempts":      spec.MaxAttempts,
		"timeout_secs":      spec.TimeoutSecs,
		"retry_strategy":    "fixed",
		"retry_delays_secs": []int{1},
	}
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v1/jobs/", "", body, &out)
	if err != nil {
		return "", fmt.Errorf("create job %s: %w", spec.Name, err)
	}
	if status != http.StatusCreated || out.ID == "" {
		return "", fmt.Errorf("create job %s: status %d", spec.Name, status)
	}
	return out.ID, nil
}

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
	backoff := 50 * time.Millisecond
	var firstErr error
	for {
		var out struct {
			ID string `json:"id"`
		}
		status, err := s.post(ctx, "/v1/jobs/"+jobID+"/trigger", key, body, &out)
		if err == nil && (status == http.StatusCreated || status == http.StatusOK) && out.ID != "" {
			return out.ID, nil
		}
		if err == nil {
			err = fmt.Errorf("status %d", status)
		}
		if firstErr == nil {
			firstErr = err
		}
		// A rejected request fails the same way again; a lost API process, a
		// server error, or a conflict while the first try is in flight is
		// worth a retry with the same key.
		if status == http.StatusBadRequest || status == http.StatusUnprocessableEntity {
			return "", fmt.Errorf("trigger job %s with key %s at %s: %w", jobID, key, at.Format(time.RFC3339Nano), err)
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("trigger job %s with key %s: %w (first error: %w; last error: %w)", jobID, key, ctx.Err(), firstErr, err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Second)
	}
}

// TimerWake is one delayed run as the timer tests see it. Times come from
// the database clock.
type TimerWake struct {
	RunID  string
	Key    string
	Status domain.RunStatus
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
			WHERE e.run_id = r.id AND e.from_status = 'delayed' AND e.to_status = 'queued'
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
		w.Status = domain.RunStatus(status)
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
	rank := int(float64(len(sorted))*p/100+0.999999) - 1
	return sorted[min(max(rank, 0), len(sorted)-1)]
}

// TimerEndpointConfig sets how a TimerEndpoint answers.
type TimerEndpointConfig struct {
	// FailAttempts answers 500 to every call whose attempt is at or below it,
	// so each run retries that many times before it succeeds. 0 never fails.
	FailAttempts int
}

// TimerCall is one call a TimerEndpoint received.
type TimerCall struct {
	// Key is the run ID the call carried (KeyHeader).
	Key     string
	Attempt int
	// At is when the call arrived, on the test's clock.
	At time.Time
	// Status is the answer, or 0 when the caller went away first, as a killed
	// process does.
	Status int
	// AnsweredAt is when the endpoint answered or saw the caller go away.
	AnsweredAt time.Time
}

// TimerEndpoint is a fake customer endpoint that records when each call
// arrives, can hold calls in flight until Release, and can fail chosen
// attempts. The failover and stall tests hold calls so a process owns runs
// at a known time; the clock tests fail first attempts so the retry timer
// runs. It runs in the test process, so kills never touch its ledger.
type TimerEndpoint struct {
	cfg    TimerEndpointConfig
	server *httptest.Server

	mu    sync.Mutex
	calls []TimerCall
	// holdFrom is the lowest attempt that waits; 0 holds nothing. changed is
	// closed and replaced on every change, so held calls look again.
	holdFrom int
	changed  chan struct{}
}

// NewTimerEndpoint starts an endpoint and closes it on tb.Cleanup, after
// releasing every held call.
func NewTimerEndpoint(tb testing.TB, cfg TimerEndpointConfig) *TimerEndpoint {
	tb.Helper()
	e := &TimerEndpoint{cfg: cfg, changed: make(chan struct{})}
	e.server = httptest.NewServer(http.HandlerFunc(e.serve))
	tb.Cleanup(func() {
		e.Release()
		e.server.Close()
	})
	return e
}

// URL is the address a job calls.
func (e *TimerEndpoint) URL() string { return e.server.URL + "/run" }

// Hold makes every call, in flight or later, wait unanswered until Release
// or until its caller goes away.
func (e *TimerEndpoint) Hold() { e.HoldFrom(1) }

// HoldFrom makes calls of attempt n or later wait, and answers the held calls
// of earlier attempts. HoldFrom(0) is Release.
func (e *TimerEndpoint) HoldFrom(n int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.holdFrom = n
	close(e.changed)
	e.changed = make(chan struct{})
}

// Release answers every held call and stops holding.
func (e *TimerEndpoint) Release() { e.HoldFrom(0) }

// Arrivals returns a copy of every call so far, in arrival order.
func (e *TimerEndpoint) Arrivals() []TimerCall {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.calls)
}

// WaitArrivals waits until at least n calls arrived, or ctx ends.
func (e *TimerEndpoint) WaitArrivals(ctx context.Context, n int) error {
	for {
		e.mu.Lock()
		got := len(e.calls)
		e.mu.Unlock()
		if got >= n {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("endpoint got %d of %d calls: %w", got, n, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (e *TimerEndpoint) serve(w http.ResponseWriter, r *http.Request) {
	// Reading the body to its end lets the server notice a caller that goes
	// away, so a held call of a killed process ends with Status 0.
	_, _ = io.Copy(io.Discard, r.Body)
	attempt, _ := strconv.Atoi(r.Header.Get("X-Attempt"))
	e.mu.Lock()
	idx := len(e.calls)
	e.calls = append(e.calls, TimerCall{Key: r.Header.Get(KeyHeader), Attempt: attempt, At: time.Now()})
	e.mu.Unlock()

	for {
		e.mu.Lock()
		held := e.holdFrom > 0 && attempt >= e.holdFrom
		changed := e.changed
		e.mu.Unlock()
		if !held {
			break
		}
		select {
		case <-changed:
		case <-r.Context().Done():
			e.answer(idx, 0)
			return
		}
	}
	status := http.StatusOK
	if attempt <= e.cfg.FailAttempts {
		status = http.StatusInternalServerError
	}
	e.answer(idx, status)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"attempt":` + strconv.Itoa(attempt) + `}`))
}

func (e *TimerEndpoint) answer(idx, status int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls[idx].Status = status
	e.calls[idx].AnsweredAt = time.Now()
}
