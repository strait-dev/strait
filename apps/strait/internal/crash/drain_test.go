//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// drainLimit is the max_concurrency of the job the drain test loads.
const drainLimit = 2

// maxInFlight is the largest number of calls that were open at the same moment.
// A call still unanswered counts as open from its arrival on.
func maxInFlight(calls []Call) int {
	type edge struct {
		at    time.Time
		delta int
	}
	var edges []edge
	for _, c := range calls {
		edges = append(edges, edge{c.At, 1})
		if !c.AnsweredAt.IsZero() {
			edges = append(edges, edge{c.AnsweredAt, -1})
		}
	}
	slices.SortFunc(edges, func(a, b edge) int {
		if c := a.at.Compare(b.at); c != 0 {
			return c
		}
		return a.delta - b.delta
	})
	open, peak := 0, 0
	for _, e := range edges {
		open += e.delta
		peak = max(peak, open)
	}
	return peak
}

// sampleSlots reads the slots a job holds every few milliseconds until the
// returned stop is called, which reports the most seen and how often it looked.
func sampleSlots(ctx context.Context, t *testing.T, s *Stack, jobID string) (stop func() (peak, samples int)) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	var wg conc.WaitGroup
	var peak, samples int
	wg.Go(func() {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			var held int
			err := s.DB.QueryRow(ctx, `SELECT count(*) FROM run_slots WHERE definition_id = $1`, jobID).Scan(&held)
			if err == nil {
				peak, samples = max(peak, held), samples+1
			}
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	})
	stop = func() (int, int) {
		cancel()
		wg.Wait()
		return peak, samples
	}
	t.Cleanup(func() { stop() })
	return stop
}

// TestWorkerDrainKeepsConcurrencyLimit stops, with SIGTERM, the worker that
// holds every slot of a job with max_concurrency while more runs wait and a
// second worker is claiming. The drain either outlasts the calls, so they
// finish on the draining worker, or ends first, so the runs are recovered and
// called again. In both the job never has more calls open or slots held than
// its limit, every run completes, and the calls of one run carry one key.
func TestWorkerDrainKeepsConcurrencyLimit(t *testing.T) {
	cases := []struct {
		name  string
		drain string
		// finishInDrain releases the calls while the worker is still draining.
		finishInDrain bool
	}{
		{"RUNS-197 calls in flight finish on the draining worker and the limit holds", "30s", true},
		{"RUNS-197 calls that outlive the drain are requeued with the same key and the limit holds", "2s", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
			defer cancel()

			s := Start(t, Config{
				Processes: jobKillProcesses(map[string]string{"WORKER_DRAIN_TIMEOUT": tc.drain}),
				Endpoint:  EndpointConfig{Dedupe: true},
			})
			gate := s.NewGate()
			jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "drained"}, JobOptions{
				EndpointURL: gate.URL(),
				Fields:      map[string]any{"max_concurrency": drainLimit},
			})
			require.NoError(t, err)
			draining, survivor := s.Process("worker-1"), s.Process("worker-2")
			// The survivor is paused so that the draining worker holds both slots.
			require.NoError(t, survivor.Pause())
			gate.Hold()

			accepted := make(map[string]string)
			for i := range 10 {
				key := fmt.Sprintf("drain-%d", i)
				accepted[key], err = s.TriggerRun(ctx, jobID, key)
				require.NoError(t, err)
			}
			_, err = gate.WaitCalls(ctx, drainLimit)
			require.NoError(t, err)

			stopSlots := sampleSlots(ctx, t, s, jobID)
			var wg conc.WaitGroup
			var exitErr error
			wg.Go(func() { exitErr = draining.Terminate(ctx) })
			require.NoError(t, survivor.Resume())

			assert.Never(t, func() bool { return len(gate.Calls()) > drainLimit },
				time.Second, 20*time.Millisecond, "a run was called while the draining worker held the limit")
			if tc.finishInDrain {
				require.True(t, draining.Running(), "the worker left with calls in flight")
				gate.Release()
				wg.Wait()
			} else {
				wg.Wait()
				// The calls of the departed worker are over; later ones pass.
				for i := range drainLimit {
					require.NoError(t, gate.WaitAbandoned(ctx, i))
				}
				gate.Release()
			}
			require.NoError(t, exitErr)

			report, err := s.WaitFinished(ctx, accepted, 3*time.Minute)
			require.NoError(t, err)
			require.Empty(t, report.Problems())
			peak, samples := stopSlots()
			assert.Equal(t, drainLimit, peak, "slots held at once, over %d samples", samples)

			calls := gate.Calls()
			assert.LessOrEqual(t, maxInFlight(calls), drainLimit, "calls open at once")
			keys := make(map[string]string)
			perRun := make(map[string]int)
			for _, c := range calls {
				perRun[c.Key]++
				if prior, ok := keys[c.Key]; ok {
					assert.Equal(t, prior, c.IdempotencyKey, "run %s was called again under another key", c.Key)
				}
				keys[c.Key] = c.IdempotencyKey
				assert.NotEmpty(t, c.IdempotencyKey)
			}
			var repeated int
			for _, n := range perRun {
				if n > 1 {
					repeated++
				}
			}
			want := 0
			if !tc.finishInDrain {
				want = drainLimit
			}
			assert.Equal(t, want, repeated, "runs called more than once")
			assert.Len(t, perRun, len(accepted))
			t.Logf("drain %s: %d calls for %d runs, %d called again, at most %d open",
				tc.drain, len(calls), len(accepted), repeated, maxInFlight(calls))
		})
	}
}
