//go:build integration

package pipelines_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// The key of a run that an event made names the event and the subscription, so no run of the
// dependency has it. The gate reads the dependency without that key, and the release after the end of
// the dependency has to decide the same.
func TestConform_ReleaseDependentsOfAnEventRun(t *testing.T) {
	for _, pairedBy := range []struct{ name, dependencyKey string }{
		{name: "no key"},
		{name: "a dependency key", dependencyKey: "batch"},
	} {
		t.Run("PIPE-228 the end of a job releases a run that an event made, paired by "+pairedBy.name, func(t *testing.T) {
			s := newTimerStack(t)
			ctx := t.Context()
			newJob := func() *domain.Job {
				return testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
			}
			upstream, downstream := newJob(), newJob()
			require.NoError(t, s.queries.CreateJobDependency(ctx,
				&domain.JobDependency{JobID: downstream.ID, DependsOnJobID: upstream.ID, Condition: "completed"}))
			create := func(job *domain.Job, state domain.RunStateName, change func(*domain.JobRun)) *domain.JobRun {
				run := testutil.BuildRun(job, &testutil.RunOpts{Status: &state})
				if pairedBy.dependencyKey != "" {
					run.Metadata = map[string]string{"dependency_key": pairedBy.dependencyKey}
				}
				change(run)
				require.NoError(t, s.queries.CreateRun(ctx, run))
				return run
			}
			held := create(downstream, domain.RunStateWaiting, func(run *domain.JobRun) {
				run.TriggeredBy = domain.TriggerEvent
				run.IdempotencyKey = "event:subscription"
			})
			done := create(upstream, domain.RunStateCompleted, func(*domain.JobRun) {})

			met, err := s.queries.AreJobDependenciesSatisfied(ctx, held)
			require.NoError(t, err)
			require.True(t, met, "the gate calls the dependency met")
			require.NoError(t, s.callback.OnJobRunTerminal(ctx, done))

			assert.Equal(t, domain.RunStateQueued, s.runState(t, held.ID))
		})
	}
}
