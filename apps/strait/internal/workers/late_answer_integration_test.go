//go:build integration

package workers

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// lateFinalizer stands in for the executor, which keeps the answer beside its attempt. Streams and the
// sweep call it at the same time.
type lateFinalizer struct {
	mu   sync.Mutex
	keep recordingRunFinalizer
}

func (f *lateFinalizer) FinalizeWorkerRunResult(ctx context.Context, task domain.WorkerTask, result workertask.Result) (domain.WorkerTaskStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keep.FinalizeWorkerRunResult(ctx, task, result)
}

// of returns what the finalizer got for one run. The sweep also finds the answers of the other runs here.
func (f *lateFinalizer) of(run *domain.JobRun) []finalizerCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return lo.Filter(f.keep.calls, func(c finalizerCall, _ int) bool { return c.runID == run.ID })
}

func TestLateAnswer(t *testing.T) {
	// endedCall cancels a run while its worker has the call, and returns once the worker is told.
	endedCall := func(t *testing.T, p *plane) (*domain.JobRun, *workerv1.TaskAssignment) {
		t.Helper()
		run := p.run()
		ctx, cancel := context.WithCancel(within(t))
		defer cancel()
		done := make(chan error, 1)
		p.background(func(context.Context) {
			_, err := p.send(ctx, run, p.job)
			done <- err
		})
		a := p.worker.waitFor(1)[0]
		require.NoError(t, p.q.UpdateRunStatus(t.Context(), run.ID, domain.RunStateRunning, domain.RunStateCanceled, nil))
		cancel()
		require.Error(t, <-done)
		require.Eventually(t, func() bool { return len(p.worker.told()) == 1 }, 10*time.Second, 5*time.Millisecond)
		require.Equal(t, "failed", p.tasks(run.ID)[0].Status)
		return run, a
	}
	// settled returns once the answer is settled: by the process that got it, or by the sweep of an engine when
	// that process is a gateway. The sweep takes answers of any age here, so it must not start while the process
	// is still settling one, which in production has the heartbeat timeout to do it.
	settled := func(t *testing.T, p *plane, f *lateFinalizer, run *domain.JobRun) finalizerCall {
		t.Helper()
		sweep := func() {
			RecoverLateResults(t.Context(), p.q, func() WorkerRunResultFinalizer { return f }, -time.Minute)
		}
		require.Eventually(t, func() bool {
			if p.gateway.id == "" {
				return len(f.of(run)) > 0 && p.tasks(run.ID)[0].Status == "completed"
			}
			sweep()
			return len(f.of(run)) > 0
		}, 10*time.Second, 20*time.Millisecond, "the late answer was dropped")
		sweep()
		require.Len(t, f.of(run), 1, "an answer is settled once")
		return f.of(run)[0]
	}

	for name, start := range planes {
		t.Run("WRK-087 the answer to a canceled run is kept, "+name, func(t *testing.T) {
			p, f := start(t), &lateFinalizer{}
			if p.gateway.id == "" {
				p.gateway.server.SetRunResultFinalizer(f)
			}
			run, a := endedCall(t, p)

			p.worker.sendResult(result(a, []byte(`{"late":true}`)))

			got := settled(t, p, f, run)
			assert.Equal(t, run.Attempt, got.task.Attempt)
			assert.Equal(t, run.ClaimGeneration, got.task.Claim(), "the answer is judged by the claim it answers")
			assert.JSONEq(t, `{"late":true}`, string(got.output))
			require.Eventually(t, func() bool { return p.tasks(run.ID)[0].Status == "completed" }, 5*time.Second, 10*time.Millisecond)

			// A worker that does not know whether its answer arrived sends it again.
			p.worker.sendResult(result(a, []byte(`{"late":"again"}`)))
			next := p.dispatchNext(1)
			assert.True(t, next.Succeeded())
			settled(t, p, f, run)
		})

		t.Run("WRK-087 an answer to a canceled run that the worker reports when it connects again is kept, "+name, func(t *testing.T) {
			p, f := start(t), &lateFinalizer{}
			if p.gateway.id == "" {
				p.gateway.server.SetRunResultFinalizer(f)
			}
			run, a := endedCall(t, p)

			p.gateway.connect("w1", workerOptions{slots: 2, work: neverAnswers, inFlight: []*workerv1.InFlightTask{{
				RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(), ClaimGeneration: a.GetClaimGeneration(),
				Status: "completed", OutputJson: []byte(`{"late":true}`),
			}}})

			got := settled(t, p, f, run)
			assert.JSONEq(t, `{"late":true}`, string(got.output))
		})

		t.Run("WRK-087 the answer to an ended call of a run that goes on is not kept, "+name, func(t *testing.T) {
			p, f := start(t), &lateFinalizer{}
			if p.gateway.id == "" {
				p.gateway.server.SetRunResultFinalizer(f)
			}
			run, a := endedCall(t, p)
			_, err := p.env.DB.Pool.Exec(t.Context(), `UPDATE runs SET state = 'queued', finished_at = NULL WHERE id = $1`, run.ID)
			require.NoError(t, err)

			p.worker.sendResult(result(a, []byte(`{"late":true}`)))
			// The worker's messages are handled in order, so the answer above was seen before this one.
			assert.True(t, p.dispatchNext(1).Succeeded())

			RecoverLateResults(t.Context(), p.q, func() WorkerRunResultFinalizer { return f }, -time.Minute)
			assert.Empty(t, f.of(run))
			assert.Equal(t, "failed", p.tasks(run.ID)[0].Status)
		})
	}
}

// dispatchNext sends another run and has the worker, which got before calls so far, answer it.
func (p *plane) dispatchNext(before int) *workertask.Result {
	p.t.Helper()
	require.Len(p.t, p.worker.assignments(), before)
	return p.dispatch(func(a *workerv1.TaskAssignment) { p.worker.sendResult(result(a, []byte(`{}`))) })
}
