package rest

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// TestSecurityFanOutLimits shows the caps that stop a pipeline from growing
// without bound at definition time.
func TestSecurityFanOutLimits(t *testing.T) {
	t.Parallel()

	steps := func(n int) []pipelineStepRequest {
		out := make([]pipelineStepRequest, n)
		for i := range out {
			out[i] = pipelineStepRequest{StepRef: fmt.Sprintf("s%d", i), JobID: "job-1"}
		}
		return out
	}

	t.Run("SEC-080 a pipeline at the step cap is accepted and one step over is refused", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, strictURLServer().validatePipelineSteps(t.Context(), steps(maxPipelineSteps)))

		err := strictURLServer().validatePipelineSteps(t.Context(), steps(maxPipelineSteps+1))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "more than")
	})

	t.Run("SEC-080 a hundred thousand steps are refused before any is inspected", func(t *testing.T) {
		t.Parallel()

		huge := make([]pipelineStepRequest, 100_000)
		err := strictURLServer().validatePipelineSteps(t.Context(), huge)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "more than")
	})

	t.Run("SEC-080 a step that fans out past the project policy is refused", func(t *testing.T) {
		t.Parallel()

		const maxFanOut = 5
		policy := &domain.PipelinePolicy{MaxFanOut: maxFanOut}

		build := func(children int) []domain.PipelineStep {
			out := make([]domain.PipelineStep, 1, 1+children)
			out[0] = domain.PipelineStep{StepRef: "root"}
			for i := range children {
				out = append(out, domain.PipelineStep{StepRef: fmt.Sprintf("c%d", i), DependsOn: []string{"root"}})
			}
			return out
		}
		require.NoError(t, policy.CheckSteps(build(maxFanOut)))
		err := policy.CheckSteps(build(maxFanOut + 1))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "max_fan_out")
	})

	t.Run("SEC-080 a chain deeper than the project policy is refused", func(t *testing.T) {
		t.Parallel()

		const maxDepth = 4
		policy := &domain.PipelinePolicy{MaxDepth: maxDepth}

		chain := func(n int) []domain.PipelineStep {
			out := make([]domain.PipelineStep, n)
			for i := range out {
				out[i] = domain.PipelineStep{StepRef: fmt.Sprintf("s%d", i)}
				if i > 0 {
					out[i].DependsOn = []string{fmt.Sprintf("s%d", i-1)}
				}
			}
			return out
		}
		require.NoError(t, policy.CheckSteps(chain(maxDepth)))
		assert.Error(t, policy.CheckSteps(chain(maxDepth+1)))
	})

	t.Run("SEC-080 a cycle is refused so a step cannot spawn itself", func(t *testing.T) {
		t.Parallel()

		cyclic := []pipelineStepRequest{
			{StepRef: "a", JobID: "job-1", DependsOn: []string{"b"}},
			{StepRef: "b", JobID: "job-1", DependsOn: []string{"a"}},
		}
		require.Error(t, strictURLServer().validatePipelineSteps(t.Context(), cyclic))

		self := []pipelineStepRequest{{StepRef: "a", JobID: "job-1", DependsOn: []string{"a"}}}
		assert.Error(t, strictURLServer().validatePipelineSteps(t.Context(), self))
	})
}

// TestSecurityRunLineageLimits shows a run cannot continue itself without
// bound.
func TestSecurityRunLineageLimits(t *testing.T) {
	t.Parallel()

	t.Run("SEC-080 a run at the lineage depth cap cannot continue", func(t *testing.T) {
		t.Parallel()

		const capDepth = 10
		var enqueued int
		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, LineageDepth: capDepth}, nil
			},
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true}, nil
			},
		}
		mq := &mockQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error { enqueued++; return nil }}
		srv := newTestServer(t, ms, mq, nil)

		_, err := srv.handleSDKContinue(context.Background(), &SDKContinueInput{RunID: "run-at-cap"})
		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		assert.Equal(t, http.StatusBadRequest, statusErr.GetStatus())
		assert.Zero(t, enqueued, "a refused continuation enqueues nothing")
	})
}

// TestSecurityChildRunLimits shows a running run cannot create runs without
// bound by spawning or continuing.
func TestSecurityChildRunLimits(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T, depth, children int) (*Server, *[]domain.JobRun, *int) {
		t.Helper()
		var enqueued []domain.JobRun
		var parentMoves int
		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, LineageDepth: depth}, nil
			},
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true}, nil
			},
			GetJobBySlugFunc: func(_ context.Context, scope store.TenantScope, _ string) (*domain.Job, error) {
				projectID := scope.ProjectID()
				return &domain.Job{ID: "job-1", ProjectID: projectID, Enabled: true}, nil
			},
			UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				parentMoves++
				return nil
			},
		}
		triggerChildCounts.set(ms, func(string) int { return children })
		t.Cleanup(func() { triggerChildCounts.remove(ms) })
		mq := &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued = append(enqueued, *run)
			return nil
		}}
		return newTestServer(t, ms, mq, nil), &enqueued, &parentMoves
	}
	spawn := func(srv *Server) error {
		_, err := srv.handleSDKSpawn(context.Background(), &SDKSpawnInput{RunID: "run-parent", Body: SDKSpawnRequest{
			JobSlug: "child", ProjectID: "proj-1", AwaitCompletion: true,
		}})
		return err
	}
	cont := func(srv *Server) error {
		_, err := srv.handleSDKContinue(context.Background(), &SDKContinueInput{RunID: "run-parent"})
		return err
	}
	status := func(t *testing.T, err error) int {
		t.Helper()
		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		return statusErr.GetStatus()
	}

	t.Run("SEC-080 a run at the lineage depth cap cannot spawn", func(t *testing.T) {
		t.Parallel()

		srv, enqueued, moves := newServer(t, domain.DefaultMaxLineageDepth, 0)
		assert.Equal(t, http.StatusBadRequest, status(t, spawn(srv)))
		assert.Empty(t, *enqueued)
		assert.Zero(t, *moves)
	})

	t.Run("SEC-080 a spawned run sits one level below its parent", func(t *testing.T) {
		t.Parallel()

		srv, enqueued, _ := newServer(t, 3, 0)
		require.NoError(t, spawn(srv))
		require.Len(t, *enqueued, 1)
		assert.Equal(t, 4, (*enqueued)[0].LineageDepth)
		assert.Equal(t, "run-parent", (*enqueued)[0].ParentRunID)
	})

	t.Run("SEC-080 a run at the child cap can neither spawn nor continue", func(t *testing.T) {
		t.Parallel()

		srv, enqueued, moves := newServer(t, 0, domain.DefaultMaxChildRuns)
		assert.Equal(t, http.StatusConflict, status(t, spawn(srv)))
		assert.Equal(t, http.StatusConflict, status(t, cont(srv)))
		assert.Empty(t, *enqueued)
		assert.Zero(t, *moves, "a refused spawn does not park its parent")
	})

	t.Run("SEC-080 a run one child below the cap can spawn", func(t *testing.T) {
		t.Parallel()

		srv, enqueued, _ := newServer(t, 0, domain.DefaultMaxChildRuns-1)
		require.NoError(t, spawn(srv))
		assert.Len(t, *enqueued, 1)
	})
}

// A run cannot start what a trigger could not: spawn and continue refuse a job
// that is disabled or paused, and the calling run stays as it was.
func TestChildRunRefusesUnavailableJob(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		job    domain.Job
		status int
		reason string
	}{
		{name: "RUNS-004 a paused job", job: domain.Job{Enabled: true, Paused: true}, status: http.StatusConflict, reason: "reason=job_paused"},
		{name: "RUNS-004 a disabled job", job: domain.Job{}, status: http.StatusBadRequest, reason: "reason=job_disabled"},
	}
	for _, tc := range tests {
		t.Run(tc.name+" takes neither a spawn nor a continuation", func(t *testing.T) {
			t.Parallel()

			var enqueued, parentMoves int
			job := func(id, projectID string) *domain.Job {
				found := tc.job
				found.ID, found.ProjectID = id, projectID
				return &found
			}
			ms := &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning}, nil
				},
				GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) { return job(id, "proj-1"), nil },
				GetJobBySlugFunc: func(_ context.Context, scope store.TenantScope, _ string) (*domain.Job, error) {
					projectID := scope.ProjectID()
					return job("job-1", projectID), nil
				},
				UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
					parentMoves++
					return nil
				},
			}
			mq := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error { enqueued++; return nil }}
			srv := newTestServer(t, ms, mq, nil)

			_, spawnErr := srv.handleSDKSpawn(context.Background(), &SDKSpawnInput{RunID: "run-parent", Body: SDKSpawnRequest{
				JobSlug: "child", ProjectID: "proj-1", AwaitCompletion: true,
			}})
			_, continueErr := srv.handleSDKContinue(context.Background(), &SDKContinueInput{RunID: "run-parent"})

			for _, err := range []error{spawnErr, continueErr} {
				var refusal *typedAPIError
				require.ErrorAs(t, err, &refusal)
				assert.Equal(t, tc.status, refusal.GetStatus())
				assert.Equal(t, []string{tc.reason}, refusal.apiError.Details)
			}
			assert.Zero(t, enqueued)
			assert.Zero(t, parentMoves, "a refused spawn does not park its parent")
		})
	}
}
