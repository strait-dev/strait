//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil"
)

// runOfNewJob creates a run, in state and under parent, of a job of its own.
func (f *pipelineRouteFixture) runOfNewJob(t *testing.T, state domain.RunStateName, parent *domain.JobRun) *domain.JobRun {
	t.Helper()
	ctx := context.Background()
	job := testutil.MustCreateJob(t, ctx, f.q, &testutil.JobOpts{ProjectID: &f.project})
	run := testutil.BuildRun(job, &testutil.RunOpts{Status: &state})
	if parent != nil {
		run.ParentRunID = parent.ID
	}
	require.NoError(t, f.q.CreateRun(ctx, run))
	return run
}

// waitingOn creates a waiting run of a new job that depends on the job of on
// under condition.
func (f *pipelineRouteFixture) waitingOn(t *testing.T, on *domain.JobRun, condition string) *domain.JobRun {
	t.Helper()
	run := f.runOfNewJob(t, domain.RunStateWaiting, nil)
	require.NoError(t, f.q.CreateJobDependency(context.Background(),
		&domain.JobDependency{JobID: run.JobID, DependsOnJobID: on.JobID, Condition: condition}))
	return run
}

func (f *pipelineRouteFixture) assertState(t *testing.T, run *domain.JobRun, want domain.RunStateName, msg string) {
	t.Helper()
	got, err := f.q.GetRun(context.Background(), run.ID)
	require.NoError(t, err)
	assert.Equal(t, want, got.Status, msg)
}

func TestIntegration_CancelReleasesJobDependents(t *testing.T) {
	cancelOne := func(f *pipelineRouteFixture, runID string) *http.Request {
		return authedProjectRequest(http.MethodPost, "/v2/runs/"+runID+"/cancel", "", f.project)
	}
	routes := append(bulkCancelRoutes()[:1:1], bulkCancelRoute{name: "of one run", request: cancelOne})
	serve := func(t *testing.T, f *pipelineRouteFixture, request *http.Request) {
		t.Helper()
		w := httptest.NewRecorder()
		publicidtest.Customer(f.srv).ServeHTTP(w, request)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	}

	for _, route := range routes {
		t.Run("PIPE-239 a cancel "+route.name+" releases what waits for any end of the run", func(t *testing.T) {
			f := newPipelineRouteFixture(t)
			run := f.runOfNewJob(t, domain.RunStateQueued, nil)
			released, held := f.waitingOn(t, run, "any"), f.waitingOn(t, run, "completed")

			serve(t, f, route.request(f, run.ID))

			f.assertState(t, run, domain.RunStateCanceled, "the run")
			f.assertState(t, released, domain.RunStateQueued, "any")
			f.assertState(t, held, domain.RunStateWaiting, "completed")
		})

		t.Run("PIPE-240 a cancel "+route.name+" releases what waits for any end of a child run", func(t *testing.T) {
			f := newPipelineRouteFixture(t)
			run := f.runOfNewJob(t, domain.RunStateQueued, nil)
			child := f.runOfNewJob(t, domain.RunStateQueued, run)
			released, held := f.waitingOn(t, child, "any"), f.waitingOn(t, child, "failed")

			serve(t, f, route.request(f, run.ID))

			f.assertState(t, child, domain.RunStateCanceled, "the child")
			f.assertState(t, released, domain.RunStateQueued, "any")
			f.assertState(t, held, domain.RunStateWaiting, "failed")
		})
	}

	t.Run("PIPE-241 a cancel of one run releases what waits for any end of a grandchild run", func(t *testing.T) {
		f := newPipelineRouteFixture(t)
		run := f.runOfNewJob(t, domain.RunStateQueued, nil)
		child := f.runOfNewJob(t, domain.RunStateQueued, run)
		grandchild := f.runOfNewJob(t, domain.RunStateQueued, child)
		released := f.waitingOn(t, grandchild, "any")

		serve(t, f, cancelOne(f, run.ID))

		f.assertState(t, grandchild, domain.RunStateCanceled, "the grandchild")
		f.assertState(t, released, domain.RunStateQueued, "any")
	})
}
