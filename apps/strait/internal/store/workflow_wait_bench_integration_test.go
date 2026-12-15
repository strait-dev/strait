//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflows"
)

// benchWorkflow is a workflow and version of a project of its own, to hang many runs on.
type benchWorkflow struct {
	project, workflow, version string
}

func newBenchWorkflow(tb testing.TB, ctx context.Context) benchWorkflow {
	tb.Helper()
	w := benchWorkflow{project: newID(), workflow: newID(), version: newID()}
	require.NoError(tb, store.New(testDB.Pool).CreateProject(ctx, &domain.Project{
		ID: w.project, OrgID: "org-wait-bench", Name: "wait bench",
	}))
	_, err := testDB.Pool.Exec(ctx, `INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, $3)`,
		w.workflow, w.project, "wf-"+w.workflow)
	require.NoError(tb, err)
	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version)
		VALUES ($1, $2, $3, 'v1', decode(repeat('ab', 32), 'hex'), 'wf', 3, 'worker', 'default', '1.0')`,
		w.version, w.project, w.workflow)
	require.NoError(tb, err)
	return w
}

// runningRuns writes n workflow runs that a call holds under claim 1, attempt 1, in one statement each.
func (w benchWorkflow) runningRuns(tb testing.TB, ctx context.Context, n int) []string {
	tb.Helper()
	ids := make([]string, n)
	for i := range ids {
		ids[i] = newID()
	}
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts, queue_name,
			dispatch_mode, payload, idempotency_key, triggered_by)
		SELECT id, $2, 'workflow', $3, $4, 'queued', 1, 3, 'default', 'worker', '{}', 'idem-' || id::text, 'manual'
		FROM unnest($1::uuid[]) AS id`, ids, w.project, w.workflow, w.version)
	require.NoError(tb, err)
	_, err = testDB.Pool.Exec(ctx, `
		UPDATE runs SET state = 'running', ready_generation = 1, started_at = now() WHERE id = ANY($1::uuid[])`, ids)
	require.NoError(tb, err)
	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		SELECT id, $2, 1, 1, interval '1 hour', now() FROM unnest($1::uuid[]) AS id`, ids, w.project)
	require.NoError(tb, err)
	return ids
}

func (w benchWorkflow) opening(run string, steps ...store.WorkflowWaitStep) store.WorkflowWaitOpening {
	return store.WorkflowWaitOpening{RunID: run, ProjectID: w.project, Attempt: 1, Claim: 1, Met: -1, MaxSteps: 1000, Steps: steps}
}

func benchFits(json.RawMessage, json.RawMessage) bool { return true }

// BenchmarkWorkflowWaitOpen is the save of a call that opens one wait: a sleep, and an event wait with no stored
// event. Each op opens on a run of its own; the round trips counted are those of the opening alone.
func BenchmarkWorkflowWaitOpen(b *testing.B) {
	ctx := context.Background()
	counter := &testutil.RoundTrips{}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	q := store.New(pool)
	w := newBenchWorkflow(b, ctx)

	cases := []struct {
		name string
		spec store.WorkflowWaitSpec
		kind domain.StepType
	}{
		{"sleep", store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep, Sleep: time.Hour}, domain.StepTypeSleep},
		{"event", store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: "bench.open"}, domain.StepTypeWaitForEvent},
	}
	for i := range cases {
		tc := &cases[i]
		b.Run(tc.name, func(b *testing.B) {
			step := waitStepOf("nap", tc.kind, tc.spec)
			var runs []string
			counter.Reset()
			b.ReportAllocs()
			for b.Loop() {
				if len(runs) == 0 {
					b.StopTimer()
					c := counter.Count()
					runs = w.runningRuns(b, ctx, 2000)
					if counter.Count() != c {
						b.Fatal("setup ran on the traced pool")
					}
					b.StartTimer()
				}
				answer, err := q.OpenWorkflowWaits(ctx, w.opening(runs[0], step), benchFits)
				if err != nil || answer.Verdict != store.WorkflowSaved {
					b.Fatalf("open: %v %v", answer.Verdict, err)
				}
				runs = runs[1:]
			}
			counter.Report(b, b.N)
		})
	}
}

// BenchmarkWorkflowEventWakes1000 is one event that wakes 1,000 waiting runs, end to end: from the send of the
// event to the commit of the last block of its timer, each run then queued with its journal row written. Each op
// is one event; the runs are made, their waits opened and their calls ended before its timer starts. Run with
// -benchtime=Nx; it reports the median and p99 of the ops, and the round trips for each run woken.
func BenchmarkWorkflowEventWakes1000(b *testing.B) {
	const runsPerEvent = 1000
	ctx := context.Background()
	counter := &testutil.RoundTrips{}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	q := store.New(pool)
	setup := store.New(testDB.Pool)
	w := newBenchWorkflow(b, ctx)
	scope, err := store.NewProjectScope(w.project)
	require.NoError(b, err)
	timers := workflows.NewWaitTimers(q, nil, slog.New(slog.DiscardHandler))

	var took []time.Duration
	counter.Reset()
	for b.Loop() {
		b.StopTimer()
		key := "bench.wake." + newID()
		step := waitStepOf("wait", domain.StepTypeWaitForEvent, store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent, EventKey: key})
		runs := w.runningRuns(b, ctx, runsPerEvent)
		for _, run := range runs {
			answer, err := setup.OpenWorkflowWaits(ctx, w.opening(run, step), benchFits)
			require.NoError(b, err)
			require.Equal(b, store.WorkflowSaved, answer.Verdict)
			_, err = setup.EndWorkflowCall(ctx, scope, store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: 1},
				func(store.WorkflowCallState) store.WorkflowCallMove {
					return store.WorkflowCallMove{To: domain.RunStateWaiting}
				})
			require.NoError(b, err)
		}
		before := counter.Count()
		b.StartTimer()

		start := time.Now()
		event := &domain.KeyEvent{
			EventKey: key, Payload: json.RawMessage(`{"n":1}`), Reach: domain.EventReach{AnyEnvironment: true, Jobs: true},
		}
		require.NoError(b, q.SendKeyEvent(ctx, scopedProject(w.project), event))
		for {
			taken, err := timers.FireTaken(ctx, func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
				return q.TakeDueTimers(ctx, timers.TimerKinds(), 500)
			})
			require.NoError(b, err)
			if len(taken) == 0 {
				break
			}
		}
		took = append(took, time.Since(start))

		b.StopTimer()
		trips := counter.Count() - before
		var queued int
		require.NoError(b, testDB.Pool.QueryRow(ctx, `
			SELECT count(*) FROM runs r JOIN workflow_run_steps s ON s.run_id = r.id AND s.state = 'completed'
			WHERE r.id = ANY($1::uuid[]) AND r.state = 'queued'`, runs).Scan(&queued))
		require.Equal(b, runsPerEvent, queued, "every run took the event and was queued")
		b.ReportMetric(float64(trips)/runsPerEvent, "rt/run")
		b.StartTimer()
	}
	slices.Sort(took)
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	b.ReportMetric(ms(took[len(took)/2]), "p50-ms")
	b.ReportMetric(ms(took[(len(took)*99)/100]), "p99-ms")
	b.ReportMetric(ms(took[len(took)-1]), "max-ms")
}
