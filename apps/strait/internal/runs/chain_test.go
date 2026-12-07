package runs_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeChainStore struct {
	fakeStore
	job    *domain.Job
	quota  *store.ProjectQuota
	spent  int64
	queued int

	policy    *domain.WorkflowPolicy
	policyErr error
	steps     []domain.WorkflowStep
}

func (s *fakeChainStore) GetWorkflowPolicyByProject(context.Context, string) (*domain.WorkflowPolicy, error) {
	return s.policy, s.policyErr
}

func (s *fakeChainStore) GetWorkflow(_ context.Context, id string) (*domain.Workflow, error) {
	return &domain.Workflow{ID: id, Version: 3}, nil
}

func (s *fakeChainStore) ListStepsByWorkflowVersion(_ context.Context, _ string, version int) ([]domain.WorkflowStep, error) {
	if version != 3 {
		return nil, nil
	}
	return s.steps, nil
}

func (s *fakeChainStore) GetJob(context.Context, string) (*domain.Job, error) { return s.job, nil }

func (s *fakeChainStore) GetProjectQuota(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
	return s.quota, nil
}

func (s *fakeChainStore) CountProjectQueuedRuns(context.Context, string) (int, error) {
	return s.queued, nil
}

func (s *fakeChainStore) CountProjectActiveRuns(context.Context, string) (int, error) { return 0, nil }

func (s *fakeChainStore) CountRunsForJobSince(context.Context, string, time.Time) (int, error) {
	return 0, nil
}

func (s *fakeChainStore) SumProjectDailyCostMicrousd(context.Context, string, string) (int64, error) {
	return s.spent, nil
}

func chainTarget() *domain.Job {
	return &domain.Job{
		ID:          testutil.ID("chain-job"),
		ProjectID:   testutil.ID("chain-project"),
		Enabled:     true,
		Version:     4,
		VersionID:   "version-4",
		Queue:       "priority",
		TimeoutSecs: 30,
		Tags:        map[string]string{"team": "billing", "source_run_id": "from-the-job"},
	}
}

func chainedRun(job *domain.Job) *domain.JobRun {
	return &domain.JobRun{
		JobID:        job.ID,
		ProjectID:    job.ProjectID,
		ParentRunID:  "source-run",
		LineageDepth: 1,
		Tags:         map[string]string{domain.ChainTagSourceRun: "source-run"},
	}
}

func TestChainEnqueue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("RUNS-236 a chained run is built from the job and pinned to its version", func(t *testing.T) {
		t.Parallel()
		job := chainTarget()
		q := &fakeQueue{}
		before := time.Now()

		require.NoError(t, runs.NewChain(&fakeChainStore{job: job}, q, nil, runs.ChainConfig{}).Enqueue(ctx, chainedRun(job)))

		require.Len(t, q.enqueued, 1)
		got := q.enqueued[0]
		assert.NotEmpty(t, got.ID)
		assert.Equal(t, domain.RunStateQueued, got.Status)
		assert.Equal(t, 1, got.Attempt)
		assert.Equal(t, 4, got.JobVersion)
		assert.Equal(t, "version-4", got.JobVersionID)
		assert.Equal(t, "priority", got.QueueName)
		assert.Equal(t, "chain:source-run", got.IdempotencyKey)
		assert.Equal(t, map[string]string{"team": "billing", "source_run_id": "source-run"}, got.Tags)
		require.NotNil(t, got.ExpiresAt)
		assert.WithinDuration(t, before.Add(90*time.Second), *got.ExpiresAt, 5*time.Second)
	})

	t.Run("RUNS-236 the configured default lifetime applies to a job without one", func(t *testing.T) {
		t.Parallel()
		job := chainTarget()
		q := &fakeQueue{}
		before := time.Now()
		chain := runs.NewChain(&fakeChainStore{job: job}, q, nil, runs.ChainConfig{DefaultRunTTL: time.Hour})

		require.NoError(t, chain.Enqueue(ctx, chainedRun(job)))

		require.Len(t, q.enqueued, 1)
		assert.WithinDuration(t, before.Add(time.Hour), *q.enqueued[0].ExpiresAt, 5*time.Second)
	})

	refused := []struct {
		name  string
		setup func(*fakeChainStore, *runs.ChainConfig)
		want  error
	}{
		{
			name:  "RUNS-236 a disabled job starts no chained run",
			setup: func(s *fakeChainStore, _ *runs.ChainConfig) { s.job.Enabled = false },
		},
		{
			name:  "RUNS-236 a paused job starts no chained run",
			setup: func(s *fakeChainStore, _ *runs.ChainConfig) { s.job.Paused = true },
		},
		{
			name:  "RUNS-236 a job of another project starts no chained run",
			setup: func(s *fakeChainStore, _ *runs.ChainConfig) { s.job.ProjectID = testutil.ID("another-project") },
			want:  runs.ErrJobNotFound,
		},
		{
			name: "RUNS-236 a project at its daily cost budget starts no chained run",
			setup: func(s *fakeChainStore, _ *runs.ChainConfig) {
				s.quota, s.spent = &store.ProjectQuota{MaxDailyCostMicrousd: 100}, 100
			},
			want: runs.ErrCostBudget,
		},
		{
			name: "RUNS-236 a project at its queued run quota starts no chained run",
			setup: func(s *fakeChainStore, _ *runs.ChainConfig) {
				s.quota, s.queued = &store.ProjectQuota{MaxQueuedRuns: 5}, 5
			},
			want: runs.ErrQueuedQuota,
		},
		{
			name: "RUNS-236 a full dead-letter queue starts no chained run",
			setup: func(_ *fakeChainStore, c *runs.ChainConfig) {
				c.DeadLetter = runs.DeadLetterLimit{
					Store:  fakeDeadLetters{perJob: 2},
					Limits: deadletter.Limits{MaxPerJob: 2, Policy: deadletter.Reject},
				}
			},
			want: runs.ErrDeadLetterFull,
		},
	}
	for _, tt := range refused {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			job := chainTarget()
			run := chainedRun(job)
			s, cfg, q := &fakeChainStore{job: job}, runs.ChainConfig{}, &fakeQueue{}
			tt.setup(s, &cfg)

			err := runs.NewChain(s, q, nil, cfg).Enqueue(ctx, run)

			require.Error(t, err)
			if tt.want != nil {
				require.ErrorIs(t, err, tt.want)
			}
			assert.Empty(t, q.enqueued)
		})
	}
}

type fakeWorkflowStarter struct {
	key  string
	held string
}

func (s *fakeWorkflowStarter) TriggerWorkflowOnce(_ context.Context, workflowID, projectID string,
	_ json.RawMessage, _, key string, _ map[string]string,
) (*domain.WorkflowRun, error) {
	s.key = key
	if s.held != "" {
		return nil, fmt.Errorf("create workflow run: %w", &store.TriggerKeyHeldError{RunID: s.held})
	}
	return &domain.WorkflowRun{ID: "started", WorkflowID: workflowID, ProjectID: projectID}, nil
}

func TestChainTriggerWorkflow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tags := map[string]string{domain.ChainTagSourceRun: "source-run"}
	chain := func(s *fakeWorkflowStarter) (*domain.WorkflowRun, error) {
		return runs.NewChain(&fakeChainStore{}, &fakeQueue{}, s, runs.ChainConfig{}).
			TriggerWorkflow(ctx, "wf", "project", nil, domain.TriggerJobCompletion, nil, tags)
	}

	t.Run("RUNS-266 the workflow run is started under the key of the run that finished", func(t *testing.T) {
		t.Parallel()
		starter := &fakeWorkflowStarter{}

		run, err := chain(starter)

		require.NoError(t, err)
		assert.Equal(t, "started", run.ID)
		assert.Equal(t, "chain:source-run", starter.key)
	})

	t.Run("RUNS-266 a held key answers with the run that holds it", func(t *testing.T) {
		t.Parallel()

		run, err := chain(&fakeWorkflowStarter{held: "first"})

		require.NoError(t, err)
		assert.Equal(t, "first", run.ID)
	})

	gated := []domain.WorkflowStep{{StepRef: "deploy", StepType: domain.WorkflowStepTypeJob}}
	policed := func(s *fakeChainStore) (*fakeWorkflowStarter, error) {
		starter := &fakeWorkflowStarter{}
		_, err := runs.NewChain(s, &fakeQueue{}, starter, runs.ChainConfig{}).
			TriggerWorkflow(ctx, "wf", "project", nil, domain.TriggerJobCompletion, nil, tags)
		return starter, err
	}

	t.Run("PIPE-021 a chained workflow that breaks the project policy is refused", func(t *testing.T) {
		t.Parallel()

		starter, err := policed(&fakeChainStore{
			policy: &domain.WorkflowPolicy{RequireApprovalForDeploy: true}, steps: gated,
		})

		require.ErrorIs(t, err, domain.ErrChainRefused)
		require.ErrorContains(t, err, "approval step is required")
		assert.Empty(t, starter.key, "the workflow was started")
	})

	t.Run("PIPE-021 a chained workflow the policy allows is started", func(t *testing.T) {
		t.Parallel()

		starter, err := policed(&fakeChainStore{policy: &domain.WorkflowPolicy{MaxDepth: 1}, steps: gated})

		require.NoError(t, err)
		assert.NotEmpty(t, starter.key)
	})

	t.Run("PIPE-021 a policy that cannot be read is tried again", func(t *testing.T) {
		t.Parallel()

		starter, err := policed(&fakeChainStore{policyErr: errors.New("connection reset")})

		require.Error(t, err)
		require.NotErrorIs(t, err, domain.ErrChainRefused)
		assert.Empty(t, starter.key)
	})
}
