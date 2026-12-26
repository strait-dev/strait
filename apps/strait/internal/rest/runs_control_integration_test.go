//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

var finalRunStatuses = []domain.RunStateName{
	domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateTimedOut, domain.RunStateExpired, domain.RunStateDeadLetter,
}

// endsIn reports whether a run of the kind can end with the status.
func endsIn(kind domain.RunKind, status domain.RunStateName) bool {
	return kind != domain.RunKindPipeline || (status != domain.RunStateExpired && status != domain.RunStateDeadLetter)
}

// TestRunsControl_REST564 pauses, resumes and cancels a run of each kind on one path.
func TestRunsControl_REST564(t *testing.T) {
	k := newKindRuns(t)
	for kind, live := range allRunKinds {
		t.Run(string(kind), func(t *testing.T) {
			id := k.run(t, kind)
			if kind == domain.RunKindJob {
				k.start(t, id) // A queued run of a job is canceled or rescheduled, not paused.
			}

			paused := runOf(t, k.post("/v2/runs/"+id+"/pause", ""), http.StatusOK)
			assert.Equal(t, domain.RunStatePaused, paused.Status)
			again := runOf(t, k.post("/v2/runs/"+id+"/pause", ""), http.StatusOK)
			assert.Equal(t, domain.RunStatePaused, again.Status, "a pause of a paused run stays as it is")

			// No run of a workflow was queued by this server, so the resume sets up its queue route.
			resumed := runOf(t, k.post("/v2/runs/"+id+"/resume", ""), http.StatusOK)
			assert.Equal(t, live, resumed.Status)
			refused := assertRefused(t, k.post("/v2/runs/"+id+"/resume", ""), http.StatusConflict, ErrorCodeInvalidRunStatus)
			assert.Equal(t, string(live), refused.RunStatus)

			canceled := runOf(t, k.post("/v2/runs/"+id+"/cancel", `{"reason":"duplicate"}`), http.StatusOK)
			assert.Equal(t, domain.RunStateCanceled, canceled.Status)
			assert.Equal(t, "duplicate", canceled.Error)
			assert.Equal(t, domain.RunStateCanceled, k.state(t, id))
		})
	}

	t.Run("a running workflow run pauses when its call ends", func(t *testing.T) {
		id := k.run(t, domain.RunKindWorkflow)
		k.start(t, id)

		answer := answered[RunControlAnswer](t, k.post("/v2/runs/"+id+"/pause", ""), http.StatusOK)

		assert.True(t, answer.PauseRequested)
		assert.Equal(t, domain.RunStateRunning, answer.Status)
		assert.Equal(t, domain.RunStateRunning, k.state(t, id))
	})

	t.Run("PIPE-311 a pause that cannot hold the job runs of the steps fails as a whole", func(t *testing.T) {
		id := k.run(t, domain.RunKindPipeline)
		k.slowWrite(t, "BEFORE UPDATE", "runs", "NEW.kind = 'job' AND NEW.state = 'paused'", `RAISE EXCEPTION 'no room';`)

		rec := k.post("/v2/runs/"+id+"/pause", "")

		assertRefused(t, rec, http.StatusInternalServerError, ErrorCodeInternalError)
		assert.NotContains(t, rec.Body.String(), "no room")
		assert.Equal(t, domain.RunStateRunning, k.state(t, id), "the run goes on")
	})
}

// TestRunsControl_REST566 cancels runs that ended already.
func TestRunsControl_REST566(t *testing.T) {
	k := newKindRuns(t)
	for kind := range allRunKinds {
		t.Run("RUNS-154 a canceled "+string(kind)+" run stays canceled, and what is left below it ends", func(t *testing.T) {
			id := k.ended(t, kind, domain.RunStateCanceled)
			var left string
			if kind == domain.RunKindPipeline {
				left = k.stepRun(t, id) // Below a pipeline run are the runs of its steps.
			} else {
				left = k.below(t, id)
			}

			answer := answered[RunControlAnswer](t, k.post("/v2/runs/"+id+"/cancel", ""), http.StatusOK)

			assert.Equal(t, domain.RunStateCanceled, answer.Status)
			assert.Positive(t, answer.ChildrenCanceled)
			assert.Equal(t, domain.RunStateCanceled, k.state(t, left))
			before := k.digest(t)
			third := answered[RunControlAnswer](t, k.post("/v2/runs/"+id+"/cancel", ""), http.StatusOK)
			assert.Zero(t, third.ChildrenCanceled)
			assert.Equal(t, before, k.digest(t), "one more cancel moves nothing")
		})

		for _, status := range finalRunStatuses {
			if !endsIn(kind, status) {
				continue
			}
			t.Run("RUNS-153 a "+string(status)+" "+string(kind)+" run is not canceled", func(t *testing.T) {
				id := k.ended(t, kind, status)
				before := k.digest(t)

				for _, operation := range []string{"cancel", "pause", "resume"} {
					refused := assertRefused(t, k.post("/v2/runs/"+id+"/"+operation, ""), http.StatusConflict, ErrorCodeInvalidRunStatus)
					assert.Equal(t, string(status), refused.RunStatus)
					assert.Equal(t, operation, refused.Operation)
				}
				assert.Equal(t, before, k.digest(t), "a refused request changes nothing")
			})
		}
	}

	t.Run("RUNS-246 a repeated bulk cancel changes nothing", func(t *testing.T) {
		ids := lo.Map(lo.Keys(allRunKinds), func(kind domain.RunKind, _ int) string { return k.run(t, kind) })
		cancel := k.sendJSON(t, "/v2/runs/bulk-cancel", k.project, map[string]any{"run_ids": ids})
		first := answered[BulkCancelResponse](t, cancel(), http.StatusOK)
		require.Equal(t, len(ids), first.Canceled)
		before := k.digest(t)

		second := answered[BulkCancelResponse](t, cancel(), http.StatusOK)

		assert.Equal(t, []int{0, len(ids), 0}, []int{second.Canceled, second.Skipped, second.Failed})
		assert.Equal(t, before, k.digest(t))
	})
}
