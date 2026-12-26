//go:build integration

package pipelines_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// PIPE-268: a step after three others starts once they all ended, whatever order they ended in: one was skipped, one
// completed and one failed with a policy that lets the run go on. When the failed one skips the steps after it, the
// step is skipped once, and the ends that come later do not start it.
func TestConform_PIPE268_AJoinOfDifferentEndsStartsOrIsSkippedOnce(t *testing.T) {
	ctx := context.Background()
	for policy, want := range map[domain.FailurePolicy]struct {
		join domain.StepRunStatus
		jobs int
	}{
		domain.Continue:       {domain.StepRunning, 1},
		domain.SkipDependents: {domain.StepSkipped, 0},
	} {
		for _, order := range [][]string{
			{"skipped", "failed", "completed"},
			{"skipped", "completed", "failed"},
			{"failed", "skipped", "completed"},
			{"failed", "completed", "skipped"},
			{"completed", "skipped", "failed"},
			{"completed", "failed", "skipped"},
		} {
			t.Run(string(policy)+" "+strings.Join(order, " "), func(t *testing.T) {
				s := newTimerStack(t)
				failed := jobStep("failed")
				failed.OnFailure = policy
				run := s.run(t, waitStep("skipped", "never"), failed, jobStep("completed"),
					jobStep("join", "skipped", "failed", "completed"))
				ends := map[string]func() error{
					"skipped": func() error { return s.callback.SkipStep(ctx, run.ID, "skipped", "not needed", "") },
					"failed":  func() error { return s.endStep(ctx, s.step(t, run.ID, "failed"), domain.RunStateFailed, nil) },
					"completed": func() error {
						return s.endStep(ctx, s.step(t, run.ID, "completed"), domain.RunStateCompleted, nil)
					},
				}
				join := s.step(t, run.ID, "join").ID
				for _, ref := range order {
					assert.Zero(t, s.jobRuns(t, join), "before %s ended", ref)
					require.NoError(t, ends[ref](), ref)
				}
				assert.Equal(t, want.join, s.step(t, run.ID, "join").Status)
				assert.Equal(t, want.jobs, s.jobRuns(t, join))
			})
		}
	}
}

// PIPE-269: an event that arrives while its run is paused ends the step that waits for it. The step after it waits for
// the resume, and each runs once.
func TestConform_PIPE269_AnEventOfAPausedRunEndsItsStepAndTheResumeStartsTheNext(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	run := s.run(t, waitStep("wait", "paid"), jobStep("next", "wait"))
	require.NoError(t, s.queries.UpdatePipelineRunStatus(ctx, run.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil))

	s.send(t, "paid", `{"n":1}`)
	s.deliver(t)
	waited := s.step(t, run.ID, "wait")
	assert.Equal(t, domain.StepCompleted, waited.Status)
	assert.Zero(t, s.openWaits(t, run.ID))
	assert.Zero(t, s.jobRuns(t, s.step(t, run.ID, "next").ID), "nothing starts in a paused run")
	assert.Equal(t, domain.WfStatusPaused, s.status(t, run.ID))

	s.send(t, "paid", `{"n":2}`)
	s.deliver(t)
	require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))
	after := s.step(t, run.ID, "wait")
	assert.JSONEq(t, string(waited.Output), string(after.Output), "a second event changes nothing")
	assert.Equal(t, waited.FinishedAt, after.FinishedAt)
	next := s.step(t, run.ID, "next")
	assert.Equal(t, domain.StepRunning, next.Status)
	assert.Equal(t, 1, s.jobRuns(t, next.ID))

	require.NoError(t, s.endStep(ctx, next, domain.RunStateCompleted, nil))
	assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
}
