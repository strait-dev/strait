package worker

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	orcstore "strait/internal/store"
)

// A read before the call that fails queues the run again and spends no attempt; one that finds the job or the
// pipeline run gone ends the run, because no later read could find it.
func TestDispatch_FailedLookupBeforeTheCall_RUNS141(t *testing.T) {
	t.Parallel()
	outage := errors.New("terminating connection due to administrator command")
	failJob := func(err error) func(*mockExecutorStore) {
		return func(st *mockExecutorStore) {
			st.getJobFn = func(context.Context, string) (*domain.Job, error) { return nil, err }
		}
	}
	failStep := func(err error) func(*mockExecutorStore) {
		return func(st *mockExecutorStore) {
			st.getPipelineStepRunFn = func(context.Context, string) (*domain.PipelineStepRun, error) { return nil, err }
		}
	}
	for name, tc := range map[string]struct {
		arrange func(*mockExecutorStore)
		step    string
		want    domain.RunStateName
	}{
		"RUNS-141 the job cannot be read":        {arrange: failJob(outage), want: domain.RunStateQueued},
		"RUNS-141 the job is gone":               {arrange: failJob(orcstore.ErrJobNotFound), want: domain.RunStateDeadLetter},
		"RUNS-141 the pipeline step is not read": {arrange: failStep(outage), step: "step-1", want: domain.RunStateQueued},
		"RUNS-141 the pipeline run is gone":      {arrange: failStep(orcstore.ErrPipelineRunNotFound), step: "step-1", want: domain.RunStateDeadLetter},
		"DISP-124 the circuit store cannot answer": {arrange: func(st *mockExecutorStore) {
			st.canDispatchFn = func(context.Context, string, time.Time) (bool, *time.Time, error) { return false, nil, outage }
		}, want: domain.RunStateQueued},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := &mockExecutorStore{}
			// One attempt: a requeue that spent it would end the run.
			st.getJobFn = func(context.Context, string) (*domain.Job, error) {
				return testJob("http://example.com/endpoint", 1, 30), nil
			}
			tc.arrange(st)
			exec := newTestExecutor(t, st, &mockExecQueue{}, time.Hour, &http.Client{Transport: refuseCalls{t}})
			run := testRun(1)
			run.PipelineStepRunID = tc.step

			exec.execute(context.Background(), run)

			calls := st.statusUpdates()
			require.Len(t, calls, 1)
			assert.Equal(t, tc.want, calls[0].to)
			if tc.want == domain.RunStateQueued {
				assert.Equal(t, lookupDeferredReason, calls[0].fields["error"], "the database error is logged, not stored on the run")
				assert.NotContains(t, calls[0].fields, "attempt")
			}
		})
	}
}

// refuseCalls fails the test when the executor calls the endpoint.
type refuseCalls struct{ t *testing.T }

func (r refuseCalls) RoundTrip(*http.Request) (*http.Response, error) {
	r.t.Error("the endpoint was called")
	return nil, errors.New("no call expected")
}
