//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	otelTrace "go.opentelemetry.io/otel/trace"
	noopTrace "go.opentelemetry.io/otel/trace/noop"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

type mockEngineStore struct {
	// The engine starts steps through the callback, which needs the rest of a store.
	mockCallbackStore

	deliveryMu sync.Mutex

	listPipelineEnvironmentIDsFn      func(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) ([]string, error)
	getPipelineFn                     func(ctx context.Context, id string) (*domain.Pipeline, error)
	getLatestPipelineCanaryFn         func(ctx context.Context, pipelineID string) (*domain.CanaryDeployment, error)
	getPipelineVersionFn              func(ctx context.Context, pipelineID string, version int) (*domain.PipelineVersion, error)
	listStepsByPipelineVerFn          func(ctx context.Context, pipelineID string, version int) ([]domain.PipelineStep, error)
	countRunningPipelineRunsFn        func(ctx context.Context, pipelineID string) (int, error)
	createPipelineRunFn               func(ctx context.Context, run *domain.PipelineRun) error
	createPipelineRunBootstrapFn      func(ctx context.Context, run *domain.PipelineRun, stepRuns []domain.PipelineStepRun, startedAt time.Time) error
	onRunLimit                        func(maxRunning int)
	isProjectRunnableFn               func(ctx context.Context, projectID string) (bool, error)
	createPipelineStepRunFn           func(ctx context.Context, sr *domain.PipelineStepRun) error
	createPipelineStepApprovalFn      func(ctx context.Context, approval *domain.PipelineStepApproval) error
	createEventTriggerFn              func(ctx context.Context, trigger *domain.EventTrigger) error
	updatePipelineRunStatusFn         func(ctx context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any) error
	updateStepRunStatusFn             func(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error
	getStepOutputsFn                  func(ctx context.Context, pipelineRunID string, stepRefs []string) (map[string]json.RawMessage, error)
	getPipelineRunFn                  func(ctx context.Context, id string) (*domain.PipelineRun, error)
	listStepRunsByPipelineRunFn       func(ctx context.Context, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error)
	getPipelineRunsByParentFn         func(ctx context.Context, parentPipelineRunID string) ([]domain.PipelineRun, error)
	getJobCostEstimateFn              func(ctx context.Context, jobID string) (*domain.JobCostEstimate, error)
	listEnabledNotificationChannelsFn func(projectID string) ([]domain.NotificationChannel, error)
	createNotificationDeliveryFn      func(d *domain.NotificationDelivery) error
}

func (m *mockEngineStore) GetPipeline(ctx context.Context, id string) (*domain.Pipeline, error) {
	if m.getPipelineFn != nil {
		return m.getPipelineFn(ctx, id)
	}
	return nil, nil
}

func (m *mockEngineStore) GetLatestPipelineCanary(ctx context.Context, _ store.ProjectScope, pipelineID string) (*domain.CanaryDeployment, error) {
	if m.getLatestPipelineCanaryFn != nil {
		return m.getLatestPipelineCanaryFn(ctx, pipelineID)
	}
	return nil, domain.ErrCanaryNotFound
}

func (m *mockEngineStore) GetPipelineVersion(ctx context.Context, pipelineID string, version int) (*domain.PipelineVersion, error) {
	if m.getPipelineVersionFn != nil {
		return m.getPipelineVersionFn(ctx, pipelineID, version)
	}
	return nil, nil
}

func (m *mockEngineStore) IsProjectRunnable(ctx context.Context, scope store.ProjectScope) (bool, error) {
	if m.isProjectRunnableFn != nil {
		return m.isProjectRunnableFn(ctx, scope.ProjectID())
	}
	return true, nil
}

func (m *mockEngineStore) ListStepsByPipelineVersion(ctx context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
	if m.listStepsByPipelineVerFn != nil {
		return m.listStepsByPipelineVerFn(ctx, pipelineID, version)
	}
	return nil, nil
}

func (m *mockEngineStore) CountRunningPipelineRuns(ctx context.Context, pipelineID string) (int, error) {
	if m.countRunningPipelineRunsFn != nil {
		return m.countRunningPipelineRunsFn(ctx, pipelineID)
	}
	return 0, nil
}

func (m *mockEngineStore) CreatePipelineRun(ctx context.Context, run *domain.PipelineRun) error {
	if m.createPipelineRunFn != nil {
		return m.createPipelineRunFn(ctx, run)
	}
	return nil
}

func (m *mockEngineStore) CreatePipelineRunBootstrap(ctx context.Context, run *domain.PipelineRun, stepRuns []domain.PipelineStepRun, startedAt time.Time, maxRunning int) error {
	if m.onRunLimit != nil {
		m.onRunLimit(maxRunning)
	}
	if m.createPipelineRunBootstrapFn != nil {
		return m.createPipelineRunBootstrapFn(ctx, run, stepRuns, startedAt)
	}
	if err := m.CreatePipelineRun(ctx, run); err != nil {
		return err
	}
	if err := m.UpdatePipelineRunStatus(ctx, run.ID, domain.WfStatusPending, domain.WfStatusRunning, map[string]any{"started_at": startedAt}); err != nil {
		return err
	}
	for i := range stepRuns {
		if err := m.CreatePipelineStepRun(ctx, &stepRuns[i]); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockEngineStore) CreatePipelineStepRun(ctx context.Context, sr *domain.PipelineStepRun) error {
	if m.createPipelineStepRunFn != nil {
		return m.createPipelineStepRunFn(ctx, sr)
	}
	return nil
}

func (m *mockEngineStore) CreatePipelineStepApproval(ctx context.Context, approval *domain.PipelineStepApproval) error {
	if m.createPipelineStepApprovalFn != nil {
		return m.createPipelineStepApprovalFn(ctx, approval)
	}
	return nil
}

func (m *mockEngineStore) CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error {
	if m.createEventTriggerFn != nil {
		return m.createEventTriggerFn(ctx, trigger)
	}
	return nil
}

func (m *mockEngineStore) UpdatePipelineRunStatus(ctx context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	if m.updatePipelineRunStatusFn != nil {
		return m.updatePipelineRunStatusFn(ctx, id, from, to, fields)
	}
	return nil
}

func (m *mockEngineStore) UpdateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
	if m.updateStepRunStatusFn != nil {
		return m.updateStepRunStatusFn(ctx, id, status, fields)
	}
	return nil
}

func (m *mockEngineStore) GetStepOutputs(ctx context.Context, pipelineRunID string, stepRefs []string) (map[string]json.RawMessage, error) {
	if m.getStepOutputsFn != nil {
		return m.getStepOutputsFn(ctx, pipelineRunID, stepRefs)
	}
	return nil, nil
}

func (m *mockEngineStore) GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error) {
	if m.getPipelineRunFn != nil {
		return m.getPipelineRunFn(ctx, id)
	}
	return nil, nil
}

func (m *mockEngineStore) ListStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	if m.listStepRunsByPipelineRunFn != nil {
		return m.listStepRunsByPipelineRunFn(ctx, pipelineRunID, limit, cursor)
	}
	return nil, nil
}

func (m *mockEngineStore) GetPipelineRunsByParent(ctx context.Context, parentPipelineRunID string) ([]domain.PipelineRun, error) {
	if m.getPipelineRunsByParentFn != nil {
		return m.getPipelineRunsByParentFn(ctx, parentPipelineRunID)
	}
	return nil, nil
}

func (m *mockEngineStore) GetOrCreatePipelineSnapshot(_ context.Context, _ *domain.Pipeline, _ []domain.PipelineStep) (*domain.PipelineSnapshot, error) {
	return &domain.PipelineSnapshot{ID: "snap-test"}, nil
}

func (m *mockEngineStore) GetPipelineSnapshotScoped(_ context.Context, _ store.ProjectScope, _ string) (*domain.PipelineSnapshot, error) {
	return nil, store.ErrPipelineSnapshotNotFound
}

func (m *mockEngineStore) CopyRunState(_ context.Context, _, _ string) error {
	return nil
}

func (m *mockEngineStore) GetJobCostEstimate(ctx context.Context, jobID string) (*domain.JobCostEstimate, error) {
	if m.getJobCostEstimateFn != nil {
		return m.getJobCostEstimateFn(ctx, jobID)
	}
	return nil, nil
}

func (m *mockEngineStore) ListEnabledNotificationChannels(_ context.Context, projectID string) ([]domain.NotificationChannel, error) {
	if m.listEnabledNotificationChannelsFn != nil {
		return m.listEnabledNotificationChannelsFn(projectID)
	}
	return nil, nil
}

func (m *mockEngineStore) CreateNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) error {
	m.deliveryMu.Lock()
	defer m.deliveryMu.Unlock()
	if m.createNotificationDeliveryFn != nil {
		return m.createNotificationDeliveryFn(d)
	}
	return nil
}

type mockEngineQueue struct {
	enqueueFn           func(ctx context.Context, run *domain.JobRun) error
	requeuePausedRunsFn func(ctx context.Context, pipelineRunID string) (int64, error)
}

func (m *mockEngineQueue) Enqueue(ctx context.Context, run *domain.JobRun) error {
	if m.enqueueFn != nil {
		return m.enqueueFn(ctx, run)
	}
	return nil
}

func (m *mockEngineQueue) RequeuePausedJobRuns(ctx context.Context, pipelineRunID string) (int64, error) {
	if m.requeuePausedRunsFn != nil {
		return m.requeuePausedRunsFn(ctx, pipelineRunID)
	}
	return 0, nil
}

func (m *mockEngineQueue) Dequeue(context.Context) (*domain.JobRun, error) {
	return nil, nil
}

func (m *mockEngineQueue) DequeueN(context.Context, int) ([]domain.JobRun, error) {
	return nil, nil
}

func TestBootstrapPipelineRunWritesRunAndStepsTogether_PIPE061(t *testing.T) {
	t.Parallel()

	insertErr := errors.New("insert failed")
	startedAt := time.Unix(1_704_067_200, 0).UTC()
	wfRun := &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-bootstrap"}
	stepRuns := []domain.PipelineStepRun{
		{ID: "sr-a", PipelineRunID: wfRun.ID, StepRef: "a"},
		{ID: "sr-b", PipelineRunID: wfRun.ID, StepRef: "b"},
	}
	var written []domain.PipelineStepRun
	ms := &mockEngineStore{
		createPipelineRunBootstrapFn: func(_ context.Context, run *domain.PipelineRun, steps []domain.PipelineStepRun, at time.Time) error {
			assert.Equal(t, wfRun.ID, run.ID)
			assert.Equal(t, startedAt, at)
			written = steps
			return insertErr
		},
		createPipelineRunFn: func(context.Context, *domain.PipelineRun) error {
			t.Error("a run was written on its own")
			return nil
		},
	}
	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	err := engine.bootstrapPipelineRun(context.Background(), wfRun, stepRuns, startedAt, 0)

	require.ErrorIs(t, err, insertErr)
	require.ErrorContains(t, err, "create pipeline bootstrap")
	assert.Equal(t, stepRuns, written)
}

func TestStartFirstStepsRespectsMaxParallelSteps(t *testing.T) {
	t.Parallel()

	statuses := make(map[string]domain.StepRunStatus)
	mockStore := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			statuses[id] = status
			return nil
		},
	}
	queue := &mockEngineQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-" + run.JobID
			return nil
		},
	}
	engine := NewPipelineEngine(mockStore, queue, slog.Default())
	steps := []domain.PipelineStep{
		{ID: "s-a", StepRef: "a", JobID: "job-a"},
		{ID: "s-b", StepRef: "b", JobID: "job-b"},
	}
	stepRuns := []domain.PipelineStepRun{
		{ID: "sr-a", PipelineRunID: "wr-1", Status: domain.StepPending, StepRef: "a"},
		{ID: "sr-b", PipelineRunID: "wr-1", Status: domain.StepPending, StepRef: "b"},
	}

	err := engine.startFirstSteps(context.Background(), &domain.PipelineRun{
		ID:               "wr-1",
		ProjectID:        "proj-1",
		MaxParallelSteps: 1,
	}, steps, stepRuns)
	require.NoError(t, err)

	assert.Equal(t, domain.StepRunning, statuses["sr-a"])
	assert.Equal(t, domain.StepWaiting, statuses["sr-b"])
}

func TestStartStepCostGateRequestsApproval_PIPE080(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		timeoutSecs        int
		wantTimeoutSeconds int
	}{
		{
			name:               "uses default timeout",
			timeoutSecs:        0,
			wantTimeoutSeconds: domain.DefaultEventTimeoutSecs,
		},
		{
			name:               "caps timeout",
			timeoutSecs:        domain.MaxEventTimeoutSecs + 10,
			wantTimeoutSeconds: domain.MaxEventTimeoutSecs,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var approval *domain.PipelineStepApproval
			var startedAt time.Time
			mockStore := &mockEngineStore{
				getJobCostEstimateFn: func(_ context.Context, jobID string) (*domain.JobCostEstimate, error) {
					assert.Equal(t, "job-costly", jobID)
					return &domain.JobCostEstimate{AvgCostMicrousd: 200}, nil
				},
				updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
					assert.Equal(t, "sr-cost-gate", id)
					assert.Equal(t, domain.StepWaiting, status)
					var ok bool
					startedAt, ok = fields["started_at"].(time.Time)
					require.True(t, ok)
					return nil
				},
				createPipelineStepApprovalFn: func(_ context.Context, got *domain.PipelineStepApproval) error {
					approval = got
					return nil
				},
			}
			engine := NewPipelineEngine(mockStore, &mockEngineQueue{}, slog.Default())
			stepRun := &domain.PipelineStepRun{ID: "sr-cost-gate", Status: domain.StepPending}
			step := &domain.PipelineStep{
				ID:                        "s-cost-gate",
				StepRef:                   "cost-gate",
				JobID:                     "job-costly",
				CostGateThresholdMicrousd: 100,
				CostGateTimeoutSecs:       tt.timeoutSecs,
			}
			wfRun := &domain.PipelineRun{ID: "wr-cost-gate", ProjectID: "proj-1"}

			err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)
			require.NoError(t, err)

			require.NotNil(t, approval)
			assert.Equal(t, pipelineCostGateApprovalID(stepRun.ID), approval.ID)
			assert.Equal(t, wfRun.ID, approval.PipelineRunID)
			assert.Equal(t, stepRun.ID, approval.PipelineStepRunID)
			assert.Equal(t, domain.ApprovalStatusPending, approval.Status)
			require.NotNil(t, approval.ExpiresAt)
			assert.Equal(t, startedAt.Add(time.Duration(tt.wantTimeoutSeconds)*time.Second), *approval.ExpiresAt)
			assert.Equal(t, domain.StepWaiting, stepRun.Status)
			require.NotNil(t, stepRun.StartedAt)
			assert.Equal(t, startedAt, *stepRun.StartedAt)
		})
	}
}

func TestStartStepCostGateReturnsApprovalError(t *testing.T) {
	t.Parallel()

	createErr := errors.New("approval insert failed")
	mockStore := &mockEngineStore{
		getJobCostEstimateFn: func(_ context.Context, _ string) (*domain.JobCostEstimate, error) {
			return &domain.JobCostEstimate{AvgCostMicrousd: 200}, nil
		},
		createPipelineStepApprovalFn: func(_ context.Context, _ *domain.PipelineStepApproval) error {
			return createErr
		},
	}
	engine := NewPipelineEngine(mockStore, &mockEngineQueue{}, slog.Default())
	stepRun := &domain.PipelineStepRun{ID: "sr-cost-gate", Status: domain.StepPending}
	step := &domain.PipelineStep{
		ID:                        "s-cost-gate",
		StepRef:                   "cost-gate",
		JobID:                     "job-costly",
		CostGateThresholdMicrousd: 100,
	}

	err := engine.startStep(context.Background(), stepRun, step, &domain.PipelineRun{ID: "wr-cost-gate", ProjectID: "proj-1"}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mark cost gate step waiting")
	assert.ErrorIs(t, err, createErr)
}

func (m *mockEngineQueue) DequeueNByProject(context.Context, int, string) ([]domain.JobRun, error) {
	return nil, nil
}

func buildWfCtx(run *domain.PipelineRun, steps []domain.PipelineStep) *wfCtx {
	byRef := make(map[string]domain.PipelineStep, len(steps))
	stepIndex := make(map[string]int, len(steps))
	for i := range steps {
		s := &steps[i]
		byRef[s.StepRef] = *s
		stepIndex[s.StepRef] = i
	}
	return &wfCtx{run: run, steps: steps, stepByRef: byRef, stepIndex: stepIndex}
}

func TestTriggerPipeline_PIPE052_PIPE056_PIPE057_PIPE059(t *testing.T) {
	t.Parallel()
	t.Run("happy path starts root steps only", func(t *testing.T) {
		t.Parallel()
		stepRunsCreated := make(map[string]domain.PipelineStepRun)
		enqueued := 0
		updateStepCalls := 0
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "step-a", JobID: "job-a", StepRef: "a"},
					{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-1"
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, from, to domain.PipelineRunStatus, _ map[string]any) error {
				require.False(t,
					from != domain.
						WfStatusPending ||
						to !=
							domain.
								WfStatusRunning,
				)

				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				stepRunsCreated[sr.StepRef] = *sr
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				if id == "sr-a" {
					require.Equal(t,
						domain.StepRunning,
						status)

					updateStepCalls++
				}
				return nil
			},
		}
		mq := &mockEngineQueue{
			enqueueFn: func(_ context.Context, run *domain.JobRun) error {
				enqueued++
				run.ID = "run-a"
				require.False(t,
					run.JobID !=
						"job-a" || run.
						PipelineStepRunID !=
						"sr-a")

				return nil
			},
		}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		wfRun, err := engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", json.RawMessage(`{"k":"v"}`), "manual", nil, nil)
		require.NoError(
			t, err)
		require.False(t,
			wfRun == nil ||
				wfRun.ID !=
					"wr-1" ||
				wfRun.
					Status != domain.
					WfStatusRunning,
		)
		require.Equal(t, 1, enqueued)
		require.NotEqual(t, 0, updateStepCalls)
		require.Equal(t,
			domain.StepWaiting,
			stepRunsCreated["b"].Status,
		)
	})

	t.Run("root steps with same concurrency_key do not run in parallel", func(t *testing.T) {
		t.Parallel()
		started := make(map[string]struct{})
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "s1", JobID: "job-1", StepRef: "a", ConcurrencyKey: "db"},
					{ID: "s2", JobID: "job-2", StepRef: "b", ConcurrencyKey: "db"},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-1"
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error { return nil },
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				if status == domain.StepRunning {
					started[id] = struct{}{}
				}
				return nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error { run.ID = "jr-" + run.JobID; return nil }}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf", "proj-1", nil, "manual", nil, nil)
		require.NoError(
			t, err)
		require.Len(t, started,
			1)
	})

	t.Run("disabled pipeline", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf", ProjectID: "proj-1", Enabled: false}, nil
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf", "proj-1", nil, "", nil, nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "disabled")
	})

	t.Run("empty steps", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf", ProjectID: "proj-1", Enabled: true}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return nil, nil
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf", "proj-1", nil, "", nil, nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "at least one step",
		)
	})

	t.Run("project mismatch", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf", ProjectID: "proj-a", Enabled: true}, nil
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf", "proj-b", nil, "", nil, nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "does not belong",
		)
	})

	t.Run("inactive project", func(t *testing.T) {
		t.Parallel()
		var listedSteps bool
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf", ProjectID: "proj-1", Enabled: true}, nil
			},
			isProjectRunnableFn: func(_ context.Context, projectID string) (bool, error) {
				require.Equal(t,
					"proj-1",
					projectID)

				return false, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				listedSteps = true
				return nil, nil
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf", "proj-1", nil, "", nil, nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "not active",
		)
		require.False(t,
			listedSteps,
		)
	})

	t.Run("GetPipeline error", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return nil, errors.New("db get pipeline failed")
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf", "proj-1", nil, "", nil, nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "get pipeline",
		)
	})

	t.Run("ListStepsByPipelineVersion error", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf", ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return nil, errors.New("db list steps failed")
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf", "proj-1", nil, "", nil, nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "list pipeline steps by version",
		)
	})

	t.Run("CreatePipelineStepRun error", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf", ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "step-a", JobID: "job-a", StepRef: "a"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-1"
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, _ *domain.PipelineStepRun) error {
				return errors.New("db create step run failed")
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf", "proj-1", nil, "", nil, nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "create step run",
		)
	})
	t.Run("bootstrap path sets pipeline_run_id on step runs", func(t *testing.T) {
		t.Parallel()

		capturedRunID := ""
		capturedStepRuns := make([]domain.PipelineStepRun, 0, 2)
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "step-a", JobID: "job-a", StepRef: "a"},
					{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
				}, nil
			},
			createPipelineRunBootstrapFn: func(_ context.Context, run *domain.PipelineRun, stepRuns []domain.PipelineStepRun, startedAt time.Time) error {
				require.NotEmpty(t, run.
					ID)
				require.False(t,
					startedAt.
						IsZero())

				capturedRunID = run.ID
				capturedStepRuns = append(capturedStepRuns[:0], stepRuns...)
				for _, sr := range stepRuns {
					require.Equal(t,
						run.ID, sr.
							PipelineRunID)
					require.NotEmpty(t, sr.
						ID)
				}
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-" + run.JobID
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		wfRun, err := engine.TriggerPipeline(context.Background(), "wf", "proj-1", nil, "manual", nil, nil)
		require.NoError(
			t, err)
		require.NotEmpty(t, wfRun.
			ID)
		require.Equal(t,
			capturedRunID,
			wfRun.ID)
		require.Len(t, capturedStepRuns,

			2)
	})
}

func TestTriggerPipeline_AppliesActiveCanaryRouting(t *testing.T) {
	t.Parallel()
	var listedVersion int
	var createdVersion int
	var createdVersionID string
	ms := &mockEngineStore{
		getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{
				ID:        id,
				ProjectID: "proj-1",
				Enabled:   true,
				Version:   1,
				VersionID: "wf-v1",
			}, nil
		},
		getLatestPipelineCanaryFn: func(_ context.Context, pipelineID string) (*domain.CanaryDeployment, error) {
			require.Equal(t,
				"wf-1", pipelineID,
			)

			return &domain.CanaryDeployment{
				PipelineID:    "wf-1",
				ProjectID:     "proj-1",
				SourceVersion: 1,
				TargetVersion: 2,
				TrafficPct:    100,
				Status:        "active",
			}, nil
		},
		getPipelineVersionFn: func(_ context.Context, pipelineID string, version int) (*domain.PipelineVersion, error) {
			require.False(t,
				pipelineID !=
					"wf-1" || version !=
					2)

			return &domain.PipelineVersion{
				PipelineID:        "wf-1",
				ProjectID:         "proj-1",
				Version:           2,
				VersionID:         "wf-v2",
				Name:              "Pipeline v2",
				Slug:              "pipeline",
				Enabled:           true,
				MaxConcurrentRuns: 4,
				MaxParallelSteps:  3,
			}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
			require.Equal(t,
				"wf-1", pipelineID,
			)

			listedVersion = version
			return []domain.PipelineStep{{ID: "step-v2", JobID: "job-v2", StepRef: "root"}}, nil
		},
		createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
			run.ID = "wr-canary"
			createdVersion = run.PipelineVersion
			createdVersionID = run.PipelineVersionID
			return nil
		},
	}
	mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		run.ID = "run-v2"
		return nil
	}}

	engine := NewPipelineEngine(ms, mq, slog.Default())
	wfRun, err := engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.Equal(t, 2, listedVersion)
	require.False(t,
		createdVersion !=
			2 || createdVersionID !=
			"wf-v2",
	)
	require.False(t,
		wfRun.PipelineVersion !=
			2 ||
			wfRun.PipelineVersionID !=
				"wf-v2")
}

func TestTriggerPipeline_SnapshotIDPopulated_PIPE053(t *testing.T) {
	t.Parallel()

	var capturedRun *domain.PipelineRun
	ms := &mockEngineStore{
		getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, VersionID: "vid-1"}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{ID: "s1", JobID: "job-1", StepRef: "a"},
			}, nil
		},
		createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
			capturedRun = run
			run.ID = "wr-1"
			return nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
		createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
			sr.ID = "sr-" + sr.StepRef
			return nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
	}
	mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error { run.ID = "jr-1"; return nil }}

	engine := NewPipelineEngine(ms, mq, slog.Default())
	wfRun, err := engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	assert.Equal(t,
		"snap-test",
		wfRun.PipelineSnapshotID,
	)
	assert.False(t,
		capturedRun !=
			nil && capturedRun.
			PipelineSnapshotID !=
			"snap-test",
	)
}

func TestTriggerPipeline_SnapshotFailureIsFatal(t *testing.T) {
	t.Parallel()

	snapshotCalled := false
	ms := &mockEngineStore{
		getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{ID: "s1", JobID: "j1", StepRef: "a"}}, nil
		},
	}
	// Override the mock snapshot to return an error.
	origGetOrCreate := ms.GetOrCreatePipelineSnapshot
	_ = origGetOrCreate

	engine := NewPipelineEngine(&snapshotFailStore{mockEngineStore: ms}, &mockEngineQueue{}, slog.Default())
	_, err := engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", nil, "manual", nil, nil)
	require.Error(t,
		err)
	assert.Contains(t, err.Error(), "create pipeline snapshot")

	_ = snapshotCalled
}

// snapshotFailStore wraps mockEngineStore but fails GetOrCreatePipelineSnapshot.
type snapshotFailStore struct {
	*mockEngineStore
}

func (s *snapshotFailStore) GetOrCreatePipelineSnapshot(_ context.Context, _ *domain.Pipeline, _ []domain.PipelineStep) (*domain.PipelineSnapshot, error) {
	return nil, errors.New("database connection failed")
}

func TestTriggerPipeline_NestingDepthExceeded(t *testing.T) {
	t.Parallel()

	ms := &mockEngineStore{
		getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
			switch id {
			case "wf-parent", "wf-child":
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			default:
				return nil, nil
			}
		},
		listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
			if pipelineID == "wf-parent" {
				return []domain.PipelineStep{{
					ID:              "step-sub",
					StepRef:         "sub",
					StepType:        domain.PipelineStepTypeSubPipeline,
					SubPipelineID:   "wf-child",
					MaxNestingDepth: 1,
				}}, nil
			}
			return []domain.PipelineStep{{ID: "child-root", StepRef: "child-root", JobID: "job-child"}}, nil
		},
		createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
			run.ID = "wr-" + run.PipelineID
			return nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
		createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
			sr.ID = "sr-" + sr.StepRef
			return nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			if id == "parent-run" {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "parent-run"}, nil
			}
			return nil, nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
	_, err := engine.TriggerSubPipeline(context.Background(), "wf-parent", "proj-1", nil, domain.TriggerPipeline, "parent-run", "")
	require.Error(t,
		err)
	require.Contains(t,
		err.Error(), "nesting depth")
}

func TestTriggerPipeline_ConcurrencyLimitReached(t *testing.T) {
	t.Parallel()

	ms := &mockEngineStore{
		getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1, MaxConcurrentRuns: 1}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{ID: "step-a", JobID: "job-a", StepRef: "a"}}, nil
		},
		countRunningPipelineRunsFn: func(_ context.Context, _ string) (int, error) {
			return 1, nil
		},
	}
	mq := &mockEngineQueue{}

	engine := NewPipelineEngine(ms, mq, slog.Default())
	_, err := engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", nil, domain.TriggerPipeline, nil, nil)
	require.Error(t,
		err)
	require.Contains(t,
		err.Error(), "max concurrent runs")
}

func TestMergePayloads_PIPE049(t *testing.T) {
	t.Parallel()
	t.Run("object merge with parent outputs", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(
			json.RawMessage(`{"a":1,"shared":"trigger"}`),
			json.RawMessage(`{"b":2,"shared":"step"}`),
			json.RawMessage(`{"p":{"ok":true}}`),
		)

		var got map[string]any
		require.NoError(
			t, json.Unmarshal(out, &got),
		)
		require.Equal(t,
			"step", got["shared"])
		require.False(t,
			got["a"] !=
				float64(1) || got["b"] !=
				float64(2))

		if _, ok := got["parent_outputs"]; !ok {
			require.Failf(t, "test failure",

				"missing parent_outputs: %+v", got)
		}
	})

	t.Run("step payload overrides non-object fallback", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(json.RawMessage(`{"a":1}`), json.RawMessage(`"step"`), nil)
		require.Equal(t,
			`"step"`,
			string(out))
	})

	t.Run("empty step payload keeps trigger payload", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(json.RawMessage(`{"a":1}`), nil, nil)
		require.Equal(t,
			`{"a":1}`,
			string(out))
	})

	t.Run("empty trigger payload keeps step payload", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(nil, json.RawMessage(`{"step":true}`), nil)
		require.Equal(t,
			`{"step":true}`,
			string(out))
	})

	t.Run("parent outputs added when trigger has payload and step is empty", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(json.RawMessage(`{"a":1}`), nil, json.RawMessage(`{"p":true}`))

		var got map[string]any
		require.NoError(
			t, json.Unmarshal(out, &got),
		)
		require.InDelta(t,
			float64(1),
			got["a"], 1e-9)

		if _, ok := got["parent_outputs"]; !ok {
			require.Failf(t, "test failure",

				"missing parent_outputs: %+v", got)
		}
	})

	t.Run("duplicate keys keep step payload value", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(json.RawMessage(`{"a":1,"keep":true}`), json.RawMessage(`{"a":2}`), nil)

		var got map[string]any
		require.NoError(
			t, json.Unmarshal(out, &got),
		)
		require.InDelta(t,
			float64(2),
			got["a"], 1e-9)
		require.Equal(t,
			true, got["keep"])
	})

	t.Run("duplicate keys keep last value within each payload", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(json.RawMessage(`{"a":1,"a":2}`), json.RawMessage(`{"b":1,"b":2}`), nil)

		var got map[string]any
		require.NoError(
			t, json.Unmarshal(out, &got),
		)
		require.InDelta(t,
			float64(2),
			got["a"], 1e-9)
		require.InDelta(t,
			float64(2),
			got["b"], 1e-9)
	})

	t.Run("escaped keys still merge", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(json.RawMessage(`{"tenant\u002did":"trigger"}`), json.RawMessage(`{"tenant\u002did":"step"}`), nil)

		var got map[string]any
		require.NoError(
			t, json.Unmarshal(out, &got),
		)
		require.Equal(t,
			"step", got["tenant-id"])
	})

	t.Run("non-object trigger falls back to object step payload", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(json.RawMessage(`"trigger"`), json.RawMessage(`{"step":true}`), nil)
		require.Equal(t, `{"step":true}`, string(out))
	})

	t.Run("object trigger falls back to non-object step payload", func(t *testing.T) {
		t.Parallel()
		out := mergePayloads(json.RawMessage(`{"trigger":true}`), json.RawMessage(`"step"`), nil)
		require.Equal(t, `"step"`, string(out))
	})
}

func TestMergedPayloadBytes_PIPE227(t *testing.T) {
	t.Parallel()

	got := mergePayloads(
		json.RawMessage(`{"z": 1, "big": 9007199254740993, "shared": "trigger"}`),
		json.RawMessage(`{"shared": "<a&b>", "nested": { "n": 1.50 }}`),
		json.RawMessage(`{"p": [ 1e2 ]}`),
	)

	//nolint:testifylint // the bytes are the contract, not the JSON value.
	assert.Equal(t,
		`{"big":9007199254740993,"nested":{"n":1.50},"parent_outputs":{"p":[1e2]},"shared":"<a&b>","z":1}`,
		string(got))
}

func BenchmarkMergePayloads(b *testing.B) {
	triggerPayload := json.RawMessage(`{"account_id":"acct-123","region":"us-east-1","attempt":1,"flags":{"dry_run":false}}`)
	stepPayload := json.RawMessage(`{"step":"validate","attempt":2,"limits":{"cpu":"500m","memory":"512Mi"}}`)
	parentOutputs := json.RawMessage(`{"extract":{"rows":1000},"normalize":{"status":"completed"}}`)
	nonObjectStepPayload := json.RawMessage(`"step"`)

	b.Run("trigger_only", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = mergePayloads(triggerPayload, nil, nil)
		}
	})
	b.Run("step_only", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = mergePayloads(nil, stepPayload, nil)
		}
	})
	b.Run("object_merge", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = mergePayloads(triggerPayload, stepPayload, nil)
		}
	})
	b.Run("object_merge_with_parent_outputs", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = mergePayloads(triggerPayload, stepPayload, parentOutputs)
		}
	})
	b.Run("non_object_step_fallback", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = mergePayloads(triggerPayload, nonObjectStepPayload, nil)
		}
	})
}

type mockCallbackStore struct {
	// lockStepsErr refuses every group of step ends.
	lockStepsErr error

	reopenStepRunsFn                    func(ctx context.Context, scope store.ProjectScope, pipelineRunID string, reopen []store.StepReopen, uncount map[string]int) (int64, error)
	getStepRunByJobRunIDFn              func(ctx context.Context, jobRunID string) (*domain.PipelineStepRun, error)
	getPipelineStepRunFn                func(ctx context.Context, id string) (*domain.PipelineStepRun, error)
	listPipelineStepRunsByIDsFn         func(ctx context.Context, ids []string) ([]domain.PipelineStepRun, error)
	updateStepRunStatusFn               func(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error
	incrementStepDepsFn                 func(ctx context.Context, pipelineRunID string, completedStepRef string) ([]depResult, error)
	incrementStepDepsIncludingFailedFn  func(ctx context.Context, pipelineRunID string, completedStepRef string) ([]depResult, error)
	incrementStepRunAttemptFn           func(ctx context.Context, id string, newAttempt int) error
	getPipelineRunFn                    func(ctx context.Context, id string) (*domain.PipelineRun, error)
	updatePipelineRunStatusFn           func(ctx context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any) error
	listStepRunsByPipelineRun           func(ctx context.Context, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error)
	listRunnableStepRunsByPipelineRunFn func(ctx context.Context, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error)
	listRunningStepRunsByPipelineRunFn  func(ctx context.Context, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error)
	listStepRunStatusesByPipelineRunFn  func(ctx context.Context, pipelineRunID string) (map[string]domain.StepRunStatus, error)
	countNonTerminalStepRunsFn          func(ctx context.Context, pipelineRunID string) (int, error)
	listFailedStepRunRefsFn             func(ctx context.Context, pipelineRunID string) ([]string, error)
	getPipelineStepCompletionSummaryFn  func(ctx context.Context, pipelineRunID string) (store.PipelineStepCompletionSummary, error)
	cancelNonTerminalStepRunsFn         func(ctx context.Context, pipelineRunID string, finishedAt time.Time, reason string) (int64, error)
	skipStepRunsByRefsFn                func(ctx context.Context, pipelineRunID string, refs []string, finishedAt time.Time) (int64, error)
	getStepOutputsFn                    func(ctx context.Context, pipelineRunID string, stepRefs []string) (map[string]json.RawMessage, error)
	listStepsByPipelineVerFn            func(ctx context.Context, pipelineID string, version int) ([]domain.PipelineStep, error)
	getPipelineFn                       func(ctx context.Context, id string) (*domain.Pipeline, error)
	getStepRunByRunAndRefFn             func(ctx context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error)
	createPipelineStepApprovalFn        func(ctx context.Context, approval *domain.PipelineStepApproval) error
	getPipelineStepApprovalFn           func(ctx context.Context, stepRunID string) (*domain.PipelineStepApproval, error)
	updatePipelineStepApprovalFn        func(ctx context.Context, id, status, approvedBy string, approvedAt *time.Time, errMsg string) error
	createAuditEventFn                  func(ctx context.Context, ev *domain.AuditEvent) error
	updateRunStatusFn                   func(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	listDependentsByDependencyJobFn     func(ctx context.Context, dependsOnJobID string) ([]domain.JobDependency, error)
	listWaitingRunsByJobIDsFn           func(ctx context.Context, jobIDs []string, limit int) ([]domain.JobRun, error)
	areJobDependenciesSatisfiedFn       func(ctx context.Context, run *domain.JobRun) (bool, error)
	getPipelineRunsByParentFn           func(ctx context.Context, parentPipelineRunID string) ([]domain.PipelineRun, error)
	getEventTriggerByStepRunIDFn        func(ctx context.Context, stepRunID string) (*domain.EventTrigger, error)
	getEventTriggerByEventKeyFn         func(ctx context.Context, eventKey string) (*domain.EventTrigger, error)
	getEventTriggerByEventKeyProjectFn  func(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error)
	updateEventTriggerStatusFn          func(ctx context.Context, id, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error
	createPipelineStepDecisionFn        func(ctx context.Context, d *domain.PipelineStepDecision) error
	markCompensationRunTerminalFn       func(ctx context.Context, jobRunID, status string, output json.RawMessage, errMsg string, finishedAt time.Time) (*domain.CompensationRun, error)
	countIncompleteCompensationRunsFn   func(ctx context.Context, pipelineRunID string) (int, error)
	scheduleRetryFn                     func(ctx context.Context, runID string, at time.Time, attempt int) error
	listPipelineEnvironmentIDsFn        func(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) ([]string, error)
	getRunEnvironmentIDFn               func(ctx context.Context, scope store.ProjectScope, runID string) (string, error)
}

func (m *mockCallbackStore) ListPipelineEnvironmentIDs(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) ([]string, error) {
	if m.listPipelineEnvironmentIDsFn != nil {
		return m.listPipelineEnvironmentIDsFn(ctx, scope, pipelineID, version)
	}
	return nil, nil
}

func (m *mockCallbackStore) GetRunEnvironmentID(ctx context.Context, scope store.ProjectScope, runID string) (string, error) {
	if m.getRunEnvironmentIDFn != nil {
		return m.getRunEnvironmentIDFn(ctx, scope, runID)
	}
	return "", nil
}

func (m *mockCallbackStore) GetEventTriggerByStepRunID(ctx context.Context, stepRunID string) (*domain.EventTrigger, error) {
	if m.getEventTriggerByStepRunIDFn != nil {
		return m.getEventTriggerByStepRunIDFn(ctx, stepRunID)
	}
	return nil, nil
}

func (m *mockCallbackStore) GetEventTriggerByEventKey(ctx context.Context, eventKey string) (*domain.EventTrigger, error) {
	if m.getEventTriggerByEventKeyFn != nil {
		return m.getEventTriggerByEventKeyFn(ctx, eventKey)
	}
	return nil, nil
}

func (m *mockCallbackStore) GetEventTriggerByEventKeyForProject(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error) {
	if m.getEventTriggerByEventKeyProjectFn != nil {
		return m.getEventTriggerByEventKeyProjectFn(ctx, eventKey, projectID)
	}
	if m.getEventTriggerByEventKeyFn != nil {
		return m.getEventTriggerByEventKeyFn(ctx, eventKey)
	}
	return nil, nil
}

func (m *mockCallbackStore) UpdateEventTriggerStatus(ctx context.Context, id, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error {
	if m.updateEventTriggerStatusFn != nil {
		return m.updateEventTriggerStatusFn(ctx, id, status, responsePayload, receivedAt, errMsg)
	}
	return nil
}

func (m *mockCallbackStore) CreatePipelineStepDecision(ctx context.Context, d *domain.PipelineStepDecision) error {
	if m.createPipelineStepDecisionFn != nil {
		return m.createPipelineStepDecisionFn(ctx, d)
	}
	return nil
}

func (m *mockCallbackStore) MarkCompensationRunTerminalByJobRunID(ctx context.Context, jobRunID, status string, output json.RawMessage, errMsg string, finishedAt time.Time) (*domain.CompensationRun, error) {
	if m.markCompensationRunTerminalFn != nil {
		return m.markCompensationRunTerminalFn(ctx, jobRunID, status, output, errMsg, finishedAt)
	}
	return nil, nil
}

func (m *mockCallbackStore) CountIncompleteCompensationRuns(ctx context.Context, pipelineRunID string) (int, error) {
	if m.countIncompleteCompensationRunsFn != nil {
		return m.countIncompleteCompensationRunsFn(ctx, pipelineRunID)
	}
	return 0, nil
}

func (m *mockCallbackStore) GetStepRunByJobRunID(ctx context.Context, jobRunID string) (*domain.PipelineStepRun, error) {
	if m.getStepRunByJobRunIDFn != nil {
		return m.getStepRunByJobRunIDFn(ctx, jobRunID)
	}
	return nil, nil
}

func (m *mockCallbackStore) GetPipelineStepRun(ctx context.Context, id string) (*domain.PipelineStepRun, error) {
	if m.getPipelineStepRunFn != nil {
		return m.getPipelineStepRunFn(ctx, id)
	}
	if m.listStepRunsByPipelineRun != nil {
		runs, err := m.listStepRunsByPipelineRun(ctx, "", 10000, nil)
		if err != nil {
			return nil, err
		}
		for i := range runs {
			if runs[i].ID == id {
				return &runs[i], nil
			}
		}
	}
	return nil, nil
}

func (m *mockCallbackStore) ListPipelineStepRunsByIDs(ctx context.Context, ids []string) ([]domain.PipelineStepRun, error) {
	if m.listPipelineStepRunsByIDsFn != nil {
		return m.listPipelineStepRunsByIDsFn(ctx, ids)
	}
	out := make([]domain.PipelineStepRun, 0, len(ids))
	for _, id := range ids {
		sr, err := m.GetPipelineStepRun(ctx, id)
		if err != nil {
			return nil, err
		}
		if sr != nil {
			out = append(out, *sr)
		}
	}
	return out, nil
}

func (m *mockCallbackStore) UpdateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
	if m.updateStepRunStatusFn != nil {
		return m.updateStepRunStatusFn(ctx, id, status, fields)
	}
	return nil
}

func (m *mockCallbackStore) UpdateStepRunStatusFrom(ctx context.Context, id string, _, to domain.StepRunStatus, fields map[string]any) error {
	if m.updateStepRunStatusFn != nil {
		return m.updateStepRunStatusFn(ctx, id, to, fields)
	}
	return nil
}

func (m *mockCallbackStore) GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error) {
	if m.getPipelineRunFn != nil {
		return m.getPipelineRunFn(ctx, id)
	}
	return nil, nil
}

func (m *mockCallbackStore) UpdatePipelineRunStatus(ctx context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	if m.updatePipelineRunStatusFn != nil {
		return m.updatePipelineRunStatusFn(ctx, id, from, to, fields)
	}
	return nil
}

func (m *mockCallbackStore) ListStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	if m.listStepRunsByPipelineRun != nil {
		return m.listStepRunsByPipelineRun(ctx, pipelineRunID, limit, cursor)
	}
	return nil, nil
}

func (m *mockCallbackStore) ListRunnableStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error) {
	if m.listRunnableStepRunsByPipelineRunFn != nil {
		return m.listRunnableStepRunsByPipelineRunFn(ctx, pipelineRunID, limit)
	}
	if m.listStepRunsByPipelineRun == nil {
		return nil, nil
	}
	runs, err := m.listStepRunsByPipelineRun(ctx, pipelineRunID, 10000, nil)
	if err != nil {
		return nil, err
	}
	runnable := make([]domain.PipelineStepRun, 0, len(runs))
	for i := range runs {
		sr := &runs[i]
		if sr.Status == domain.StepRunning || sr.Status.IsTerminal() {
			continue
		}
		if sr.DepsCompleted == sr.DepsRequired {
			runnable = append(runnable, *sr)
		}
	}
	return runnable, nil
}

func (m *mockCallbackStore) ListRunningStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error) {
	if m.listRunningStepRunsByPipelineRunFn != nil {
		return m.listRunningStepRunsByPipelineRunFn(ctx, pipelineRunID, limit)
	}
	if m.listStepRunsByPipelineRun == nil {
		return nil, nil
	}
	runs, err := m.listStepRunsByPipelineRun(ctx, pipelineRunID, 10000, nil)
	if err != nil {
		return nil, err
	}
	running := make([]domain.PipelineStepRun, 0, len(runs))
	for i := range runs {
		sr := &runs[i]
		if sr.Status == domain.StepRunning {
			running = append(running, *sr)
		}
	}
	return running, nil
}

func (m *mockCallbackStore) ListStepRunStatusesByPipelineRun(ctx context.Context, pipelineRunID string) (map[string]domain.StepRunStatus, error) {
	if m.listStepRunStatusesByPipelineRunFn != nil {
		return m.listStepRunStatusesByPipelineRunFn(ctx, pipelineRunID)
	}
	if m.listStepRunsByPipelineRun == nil {
		return map[string]domain.StepRunStatus{}, nil
	}
	runs, err := m.listStepRunsByPipelineRun(ctx, pipelineRunID, 10000, nil)
	if err != nil {
		return nil, err
	}
	statuses := make(map[string]domain.StepRunStatus, len(runs))
	for i := range runs {
		sr := &runs[i]
		statuses[sr.StepRef] = sr.Status
	}
	return statuses, nil
}

func (m *mockCallbackStore) CountNonTerminalStepRuns(ctx context.Context, pipelineRunID string) (int, error) {
	if m.countNonTerminalStepRunsFn != nil {
		return m.countNonTerminalStepRunsFn(ctx, pipelineRunID)
	}
	if m.listStepRunsByPipelineRun != nil {
		runs, err := m.listStepRunsByPipelineRun(ctx, pipelineRunID, 10000, nil)
		if err != nil {
			return 0, err
		}
		count := 0
		for i := range runs {
			sr := &runs[i]
			if !sr.Status.IsTerminal() {
				count++
			}
		}
		return count, nil
	}
	return 0, nil
}

func (m *mockCallbackStore) ListFailedStepRunRefs(ctx context.Context, pipelineRunID string) ([]string, error) {
	if m.listFailedStepRunRefsFn != nil {
		return m.listFailedStepRunRefsFn(ctx, pipelineRunID)
	}
	if m.listStepRunsByPipelineRun != nil {
		runs, err := m.listStepRunsByPipelineRun(ctx, pipelineRunID, 10000, nil)
		if err != nil {
			return nil, err
		}
		refs := make([]string, 0, len(runs))
		for i := range runs {
			sr := &runs[i]
			if sr.Status == domain.StepFailed {
				refs = append(refs, sr.StepRef)
			}
		}
		return refs, nil
	}
	return nil, nil
}

func (m *mockCallbackStore) GetPipelineStepCompletionSummary(ctx context.Context, pipelineRunID string) (store.PipelineStepCompletionSummary, error) {
	if m.getPipelineStepCompletionSummaryFn != nil {
		return m.getPipelineStepCompletionSummaryFn(ctx, pipelineRunID)
	}
	count, err := m.CountNonTerminalStepRuns(ctx, pipelineRunID)
	if err != nil {
		return store.PipelineStepCompletionSummary{}, err
	}
	refs, err := m.ListFailedStepRunRefs(ctx, pipelineRunID)
	if err != nil {
		return store.PipelineStepCompletionSummary{}, err
	}
	return store.PipelineStepCompletionSummary{NonTerminalCount: count, FailedStepRefs: refs}, nil
}

func (m *mockCallbackStore) CancelNonTerminalStepRuns(ctx context.Context, pipelineRunID string, finishedAt time.Time, reason string) (int64, error) {
	if m.cancelNonTerminalStepRunsFn != nil {
		return m.cancelNonTerminalStepRunsFn(ctx, pipelineRunID, finishedAt, reason)
	}
	if m.listStepRunsByPipelineRun == nil {
		return 0, nil
	}
	runs, err := m.listStepRunsByPipelineRun(ctx, pipelineRunID, 10000, nil)
	if err != nil {
		return 0, err
	}
	if m.updateStepRunStatusFn == nil {
		return 0, nil
	}
	var count int64
	for i := range runs {
		sr := &runs[i]
		if sr.Status.IsTerminal() {
			continue
		}
		fields := map[string]any{"finished_at": finishedAt}
		if reason != "" {
			fields["error"] = reason
		}
		if err := m.updateStepRunStatusFn(ctx, sr.ID, domain.StepCanceled, fields); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

func (m *mockCallbackStore) SkipStepRunsByRefs(ctx context.Context, pipelineRunID string, refs []string, finishedAt time.Time) (int64, error) {
	if m.skipStepRunsByRefsFn != nil {
		return m.skipStepRunsByRefsFn(ctx, pipelineRunID, refs, finishedAt)
	}
	if m.listStepRunsByPipelineRun == nil {
		return 0, nil
	}
	want := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		want[ref] = struct{}{}
	}
	runs, err := m.listStepRunsByPipelineRun(ctx, pipelineRunID, 10000, nil)
	if err != nil {
		return 0, err
	}
	if m.updateStepRunStatusFn == nil {
		return 0, nil
	}
	var count int64
	for i := range runs {
		sr := &runs[i]
		if _, ok := want[sr.StepRef]; !ok || sr.Status.IsTerminal() {
			continue
		}
		if err := m.updateStepRunStatusFn(ctx, sr.ID, domain.StepSkipped, map[string]any{"finished_at": finishedAt}); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

func (m *mockCallbackStore) GetStepOutputs(ctx context.Context, pipelineRunID string, stepRefs []string) (map[string]json.RawMessage, error) {
	if m.getStepOutputsFn != nil {
		return m.getStepOutputsFn(ctx, pipelineRunID, stepRefs)
	}
	return nil, nil
}

func (m *mockCallbackStore) ListStepsByPipelineVersion(ctx context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
	if m.listStepsByPipelineVerFn != nil {
		return m.listStepsByPipelineVerFn(ctx, pipelineID, version)
	}
	return nil, nil
}

func (m *mockCallbackStore) GetPipeline(ctx context.Context, id string) (*domain.Pipeline, error) {
	if m.getPipelineFn != nil {
		return m.getPipelineFn(ctx, id)
	}
	return nil, nil
}

func (m *mockCallbackStore) GetStepRunByPipelineRunAndRef(ctx context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
	if m.getStepRunByRunAndRefFn != nil {
		return m.getStepRunByRunAndRefFn(ctx, pipelineRunID, stepRef)
	}
	return nil, nil
}

func (m *mockCallbackStore) CreatePipelineStepApproval(ctx context.Context, approval *domain.PipelineStepApproval) error {
	if m.createPipelineStepApprovalFn != nil {
		return m.createPipelineStepApprovalFn(ctx, approval)
	}
	return nil
}

func (m *mockCallbackStore) GetPipelineStepApprovalByStepRunID(ctx context.Context, stepRunID string) (*domain.PipelineStepApproval, error) {
	if m.getPipelineStepApprovalFn != nil {
		return m.getPipelineStepApprovalFn(ctx, stepRunID)
	}
	return nil, nil
}

func (m *mockCallbackStore) UpdatePipelineStepApproval(ctx context.Context, id, status, approvedBy string, approvedAt *time.Time, errMsg string) error {
	if m.updatePipelineStepApprovalFn != nil {
		return m.updatePipelineStepApprovalFn(ctx, id, status, approvedBy, approvedAt, errMsg)
	}
	return nil
}

func (m *mockCallbackStore) AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error {
	for _, ev := range events {
		if m.createAuditEventFn == nil {
			continue
		}
		if err := m.createAuditEventFn(ctx, ev); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockCallbackStore) IncrementStepRunAttempt(ctx context.Context, id string, newAttempt int) error {
	if m.incrementStepRunAttemptFn != nil {
		return m.incrementStepRunAttemptFn(ctx, id, newAttempt)
	}
	return nil
}

func (m *mockCallbackStore) UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	if m.updateRunStatusFn != nil {
		return m.updateRunStatusFn(ctx, id, from, to, fields)
	}
	return nil
}

func (m *mockCallbackStore) ListDependentsByDependencyJob(ctx context.Context, dependsOnJobID string) ([]domain.JobDependency, error) {
	if m.listDependentsByDependencyJobFn != nil {
		return m.listDependentsByDependencyJobFn(ctx, dependsOnJobID)
	}
	return nil, nil
}

func (m *mockCallbackStore) ListWaitingRunsByJobIDs(ctx context.Context, jobIDs []string, limit int) ([]domain.JobRun, error) {
	if m.listWaitingRunsByJobIDsFn != nil {
		return m.listWaitingRunsByJobIDsFn(ctx, jobIDs, limit)
	}
	return nil, nil
}

func (m *mockCallbackStore) AreJobDependenciesSatisfied(ctx context.Context, run *domain.JobRun) (bool, error) {
	if m.areJobDependenciesSatisfiedFn != nil {
		return m.areJobDependenciesSatisfiedFn(ctx, run)
	}
	return true, nil
}

func (m *mockCallbackStore) GetPipelineSnapshot(_ context.Context, _, _ string) (*domain.PipelineSnapshot, error) {
	return nil, nil // Fallback to live table by default in tests.
}

func (m *mockCallbackStore) ListStepRunsWithCounts(ctx context.Context, _ store.ProjectScope, pipelineRunID string) ([]domain.PipelineStepRun, error) {
	return m.ListStepRunsByPipelineRun(ctx, pipelineRunID, 10000, nil)
}

func (m *mockCallbackStore) ReopenStepRuns(ctx context.Context, scope store.ProjectScope, pipelineRunID string, reopen []store.StepReopen, uncount map[string]int) (int64, error) {
	if m.reopenStepRunsFn != nil {
		return m.reopenStepRunsFn(ctx, scope, pipelineRunID, reopen, uncount)
	}
	return int64(len(reopen)), nil
}

func (m *mockCallbackStore) ScheduleRetry(ctx context.Context, runID string, at time.Time, attempt int) error {
	if m.scheduleRetryFn != nil {
		return m.scheduleRetryFn(ctx, runID, at, attempt)
	}
	return nil
}

func (m *mockCallbackStore) GetPipelineRunsByParent(ctx context.Context, parentPipelineRunID string) ([]domain.PipelineRun, error) {
	if m.getPipelineRunsByParentFn != nil {
		return m.getPipelineRunsByParentFn(ctx, parentPipelineRunID)
	}
	return nil, nil
}

func TestStepCallback_OnJobRunTerminal_PIPE070(t *testing.T) {
	t.Parallel()
	t.Run("nil run no-op", func(t *testing.T) {
		t.Parallel()
		cb := NewStepCallback(&mockCallbackStore{}, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.OnJobRunTerminal(context.
				Background(),
				nil))
	})

	t.Run("missing pipeline step run id no-op", func(t *testing.T) {
		t.Parallel()
		cb := NewStepCallback(&mockCallbackStore{}, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", Status: domain.RunStateCompleted})
		require.NoError(
			t, err)
	})

	t.Run("already terminal step no-op", func(t *testing.T) {
		t.Parallel()
		getCalled := 0
		ms := &mockCallbackStore{
			getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
				getCalled++
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepCompleted}, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateCompleted})
		require.NoError(
			t, err)
		require.Equal(t, 1, getCalled)
	})

	t.Run("completed run updates step and pipeline", func(t *testing.T) {
		t.Parallel()
		counted := false
		stepUpdated := false
		ms := &mockCallbackStore{
			getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
				if id == "sr-1" {
					require.Equal(t,
						domain.StepCompleted,
						status,
					)

					if _, ok := fields["output"]; !ok {
						require.Failf(t, "test failure",

							"expected output field: %+v", fields)
					}
					stepUpdated = true
				}
				return nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-1", StepRef: "s1", Status: domain.StepCompleted}}, nil
			},
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "s1", StepRef: "s1"}}, nil
			},
			incrementStepDepsFn: func(_ context.Context, pipelineRunID, stepRef string) ([]depResult, error) {
				if pipelineRunID == "wr-1" && stepRef == "s1" {
					counted = true
				}
				return nil, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateCompleted, Result: json.RawMessage(`{"ok":true}`)})
		require.NoError(
			t, err)
		require.False(t,
			!stepUpdated ||
				!counted,
		)
	})

	t.Run("failed run applies fail_pipeline policy", func(t *testing.T) {
		t.Parallel()
		pipelineFailed := false
		canceledDependents := 0
		ms := &mockCallbackStore{
			getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-fail", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				require.False(t,
					id == "sr-fail" &&
						status !=
							domain.StepFailed,
				)

				if id == "sr-other" && status == domain.StepCanceled {
					canceledDependents++
				}
				return nil
			},
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{StepRef: "s1", OnFailure: domain.FailPipeline},
					{StepRef: "s2"},
				}, nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, from, to domain.PipelineRunStatus, _ map[string]any) error {
				require.False(t,
					from != domain.
						WfStatusRunning ||
						to !=
							domain.
								WfStatusFailed,
				)

				pipelineFailed = true
				return nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "sr-fail", StepRef: "s1", Status: domain.StepFailed},
					{ID: "sr-other", StepRef: "s2", Status: domain.StepWaiting},
				}, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-fail", Status: domain.RunStateFailed, Error: "boom"})
		require.NoError(
			t, err)
		require.True(t,
			pipelineFailed,
		)
		require.Equal(t, 1, canceledDependents)
	})

	t.Run("canceled run maps to step canceled", func(t *testing.T) {
		t.Parallel()
		statusSeen := domain.StepPending
		ms := &mockCallbackStore{
			getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, status domain.StepRunStatus, _ map[string]any) error {
				statusSeen = status
				return nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-1", StepRef: "s1", Status: domain.StepCanceled}}, nil
			},
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateCanceled})
		require.NoError(
			t, err)
		require.Equal(t,
			domain.StepCanceled,
			statusSeen,
		)
	})
}

func TestStepCallback_OnJobRunTerminal_PausedPipelineDoesNotScheduleChildren_PIPE131(t *testing.T) {
	t.Parallel()
	enqueueCalled := false
	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-parent", PipelineRunID: "wr-1", StepRef: "parent", Status: domain.StepRunning}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			require.False(t,
				id == "sr-parent" &&
					status !=
						domain.
							StepCompleted,
			)

			return nil
		},
		incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
			return []depResult{{StepRunID: "sr-child", StepRef: "child", DepsCompleted: 1, DepsRequired: 1}}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, Status: domain.WfStatusPaused}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{ID: "step-parent", StepRef: "parent"}, {ID: "step-child", StepRef: "child", JobID: "job-1", DependsOn: []string{"parent"}}}, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-parent", StepRef: "parent", Status: domain.StepCompleted},
				{ID: "sr-child", StepRef: "child", Status: domain.StepWaiting},
			}, nil
		},
	}
	mq := &mockEngineQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
		enqueueCalled = true
		return nil
	}}

	cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, mq, slog.Default()), slog.Default())
	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-parent", Status: domain.RunStateCompleted})
	require.NoError(
		t, err)
	require.False(t,
		enqueueCalled,
	)
}

func TestMapRunStatusToStepStatus(t *testing.T) {
	t.Parallel()
	result := json.RawMessage(`{"ok":true}`)
	tests := []struct {
		name       string
		run        domain.JobRun
		want       domain.StepRunStatus
		wantFields map[string]any
	}{
		{
			name:       "PIPE-072 a completed job run completes the step and keeps its result",
			run:        domain.JobRun{Status: domain.RunStateCompleted, Result: result},
			want:       domain.StepCompleted,
			wantFields: map[string]any{"output": result},
		},
		{
			name:       "PIPE-072 a canceled job run cancels the step",
			run:        domain.JobRun{Status: domain.RunStateCanceled},
			want:       domain.StepCanceled,
			wantFields: map[string]any{},
		},
		{
			name:       "PIPE-072 a failed job run fails the step with its error",
			run:        domain.JobRun{Status: domain.RunStateFailed, FailureReason: domain.FailureReasonJobError, Error: "boom"},
			want:       domain.StepFailed,
			wantFields: map[string]any{"error": "boom"},
		},
		{
			name:       "PIPE-072 a dead_letter job run fails the step with its error",
			run:        domain.JobRun{Status: domain.RunStateDeadLetter, FailureReason: domain.FailureReasonCrash, Error: "heartbeat lost"},
			want:       domain.StepFailed,
			wantFields: map[string]any{"error": "heartbeat lost"},
		},
		{
			name:       "PIPE-072 a timed_out job run without an error names its status",
			run:        domain.JobRun{Status: domain.RunStateTimedOut},
			want:       domain.StepFailed,
			wantFields: map[string]any{"error": "job run ended with status timed_out"},
		},
		{
			name:       "PIPE-072 an expired job run fails the step with its error",
			run:        domain.JobRun{Status: domain.RunStateExpired, Error: "run expired"},
			want:       domain.StepFailed,
			wantFields: map[string]any{"error": "run expired"},
		},
		{
			name:       "PIPE-072 a job run in a state that is not an end fails the step with a status message",
			run:        domain.JobRun{Status: domain.RunStateQueued},
			want:       domain.StepFailed,
			wantFields: map[string]any{"error": "job run ended with unexpected status queued"},
		},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			status, fields := mapRunStatusToStepStatus(&tt.run)
			require.Equal(t, tt.want, status)
			require.Equal(t, tt.wantFields, fields)
		})
	}
}

func TestMapRunStatusToStepStatus_Exhaustive(t *testing.T) {
	t.Parallel()
	t.Run("StatusCompleted includes output when result present", func(t *testing.T) {
		t.Parallel()
		status, fields := mapRunStatusToStepStatus(&domain.JobRun{
			Status: domain.RunStateCompleted,
			Result: json.RawMessage(`{"ok":true}`),
		})
		require.Equal(t,
			domain.StepCompleted,
			status,
		)

		output, ok := fields["output"]
		require.True(t,
			ok)

		raw, ok := output.(json.RawMessage)
		require.False(t,
			!ok || string(raw) != `{"ok":true}`,
		)
	})

	t.Run("StatusCompleted with empty result has no output", func(t *testing.T) {
		t.Parallel()
		status, fields := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateCompleted})
		require.Equal(t,
			domain.StepCompleted,
			status,
		)

		if _, ok := fields["output"]; ok {
			require.Failf(t, "test failure",

				"did not expect output field, got %+v", fields)
		}
	})

	t.Run("StatusCanceled maps to StepCanceled", func(t *testing.T) {
		t.Parallel()
		status, _ := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateCanceled})
		require.Equal(t,
			domain.StepCanceled,
			status,
		)
	})

	t.Run("StatusFailed maps to StepFailed and sets error", func(t *testing.T) {
		t.Parallel()
		status, fields := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateFailed})
		require.Equal(t,
			domain.StepFailed,
			status)

		errVal, ok := fields["error"].(string)
		require.False(t,
			!ok || !strings.Contains(errVal,
				"job run ended with status",
			))
	})

	t.Run("StatusTimedOut maps to StepFailed and sets error", func(t *testing.T) {
		t.Parallel()
		status, fields := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateTimedOut})
		require.Equal(t,
			domain.StepFailed,
			status)

		if _, ok := fields["error"]; !ok {
			require.Failf(t, "test failure",

				"expected error field, got %+v", fields)
		}
	})

	t.Run("StatusCrashed maps to StepFailed and sets error", func(t *testing.T) {
		t.Parallel()
		status, fields := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateDeadLetter})
		require.Equal(t,
			domain.StepFailed,
			status)

		if _, ok := fields["error"]; !ok {
			require.Failf(t, "test failure",

				"expected error field, got %+v", fields)
		}
	})

	t.Run("StatusSystemFailed maps to StepFailed and sets error", func(t *testing.T) {
		t.Parallel()
		status, fields := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateDeadLetter})
		require.Equal(t,
			domain.StepFailed,
			status)

		if _, ok := fields["error"]; !ok {
			require.Failf(t, "test failure",

				"expected error field, got %+v", fields)
		}
	})

	t.Run("StatusExpired maps to StepFailed and sets error", func(t *testing.T) {
		t.Parallel()
		status, fields := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateExpired})
		require.Equal(t,
			domain.StepFailed,
			status)

		if _, ok := fields["error"]; !ok {
			require.Failf(t, "test failure",

				"expected error field, got %+v", fields)
		}
	})

	t.Run("StatusFailed with explicit Error uses that string", func(t *testing.T) {
		t.Parallel()
		status, fields := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateFailed, Error: "boom"})
		require.Equal(t,
			domain.StepFailed,
			status)
		require.Equal(t,
			"boom", fields["error"])
	})

	t.Run("StatusFailed with empty Error uses fallback message", func(t *testing.T) {
		t.Parallel()
		status, fields := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateFailed})
		require.Equal(t,
			domain.StepFailed,
			status)

		errVal, ok := fields["error"].(string)
		require.False(t,
			!ok || !strings.Contains(errVal,
				"job run ended with status",
			))
	})

	t.Run("unknown status defaults to StepFailed", func(t *testing.T) {
		t.Parallel()
		status, _ := mapRunStatusToStepStatus(&domain.JobRun{Status: domain.RunStateName("bogus")})
		require.Equal(t,
			domain.StepFailed,
			status)
	})
}

func TestCancelRemainingSteps_Engine(t *testing.T) {
	t.Parallel()
	t.Run("cancels non-terminal steps", func(t *testing.T) {
		t.Parallel()
		updated := make(map[string]domain.StepRunStatus)
		ms := &mockCallbackStore{
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "sr-completed", Status: domain.StepCompleted},
					{ID: "sr-running", Status: domain.StepRunning},
					{ID: "sr-pending", Status: domain.StepPending},
				}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				updated[id] = status
				return nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.cancelRemainingSteps(context.Background(), "p-1", "wr-1")
		require.NoError(
			t, err)

		testutil.AssertEqual(t, updated, map[string]domain.StepRunStatus{
			"sr-running": domain.StepCanceled,
			"sr-pending": domain.StepCanceled,
		})
		if _, ok := updated["sr-completed"]; ok {
			require.Fail(t,

				"completed step should not be canceled")
		}
	})

	t.Run("skips all terminal", func(t *testing.T) {
		t.Parallel()
		updateCalls := 0
		ms := &mockCallbackStore{
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "sr-completed", Status: domain.StepCompleted},
					{ID: "sr-failed", Status: domain.StepFailed},
					{ID: "sr-skipped", Status: domain.StepSkipped},
				}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				updateCalls++
				return nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.cancelRemainingSteps(context.Background(), "p-1", "wr-1")
		require.NoError(
			t, err)
		require.Equal(t, 0, updateCalls)
	})

	t.Run("store list error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, errors.New("list failed")
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.cancelRemainingSteps(context.Background(), "p-1", "wr-1")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "cancel non-terminal step runs",
		)
	})

	t.Run("store update error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-running", Status: domain.StepRunning}}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return errors.New("update failed")
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.cancelRemainingSteps(context.Background(), "p-1", "wr-1")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "cancel non-terminal step runs",
		)
	})
}

func TestStepCallback_OnJobRunTerminal_GetStepRunError_PIPE074(t *testing.T) {
	t.Parallel()
	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return nil, errors.New("boom")
		},
	}
	cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateCompleted})
	require.Error(t,
		err)
	assert.Contains(
		t, err.Error(), "lock pipeline step of job run",
	)
}

func TestStepCallback_OnJobRunTerminal_UpdateStepRunStatusErrorWrapped(t *testing.T) {
	t.Parallel()
	baseErr := errors.New("write failed")
	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "s1"}}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return baseErr
		},
	}

	cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateCompleted})
	require.Error(t,
		err)
	assert.Contains(t, err.Error(), "resolve step runs")
	assert.ErrorIs(t, err, baseErr)
}

func TestStepCallback_OnJobRunTerminal_CheckStepRetryErrorWrapped(t *testing.T) {
	t.Parallel()
	baseErr := errors.New("pipeline lookup failed")
	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Attempt: 1, Status: domain.StepRunning}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return nil, baseErr
		},
	}

	cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateFailed, Error: "boom"})
	require.Error(t,
		err)
	assert.Contains(t, err.Error(), "lock pipeline step of job run")
	assert.ErrorIs(t, err, baseErr)
}

func TestStepCallback_OnJobRunTerminal_ProcessCompletedStepErrorWrapped(t *testing.T) {
	t.Parallel()
	baseErr := errors.New("deps update failed")
	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "s1"}}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		incrementStepDepsFn: func(context.Context, string, string) ([]depResult, error) {
			return nil, baseErr
		},
	}

	cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateCompleted})
	require.Error(t,
		err)
	assert.Contains(t, err.Error(), "resolve step runs")
	assert.ErrorIs(t, err, baseErr)
}

func TestStepCallback_OnJobRunTerminal_ProcessFailedStepErrorWrapped(t *testing.T) {
	t.Parallel()
	baseErr := errors.New("update pipeline status failed")
	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Attempt: 1, Status: domain.StepRunning}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "s1", RetryMaxAttempts: 0, OnFailure: domain.FailPipeline}}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return baseErr
		},
	}

	cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateFailed, Error: "boom"})
	require.Error(t,
		err)
	assert.Contains(t, err.Error(), "process failed step s1")
	assert.ErrorIs(t, err, baseErr)
}

func TestStepCallback_OnJobRunTerminal_FanInStartsChildren(t *testing.T) {
	t.Parallel()
	counted := false
	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-a", PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepRunning}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			require.False(t,
				id == "sr-a" &&
					status != domain.
						StepCompleted,
			)

			return nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning, ProjectID: "proj-1"}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{ID: "step-a", StepRef: "a", JobID: "job-a"}, {ID: "step-b", StepRef: "b", JobID: "job-b", DependsOn: []string{"a"}}}, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{{ID: "sr-a", StepRef: "a", Status: domain.StepCompleted}, {ID: "sr-b", StepRef: "b", Status: domain.StepWaiting, PipelineStepID: "step-b"}}, nil
		},
		getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
			return map[string]json.RawMessage{"a": json.RawMessage(`{"ok":true}`)}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
		incrementStepDepsFn: func(_ context.Context, pipelineRunID, stepRef string) ([]depResult, error) {
			if pipelineRunID == "wr-1" && stepRef == "a" {
				counted = true
			}
			return []depResult{{StepRunID: "sr-b", StepRef: "b", DepsCompleted: 1, DepsRequired: 1}}, nil
		},
	}
	mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		run.ID = "job-run-b"
		if run.JobID != "job-b" {
			return fmt.Errorf("unexpected job id %s", run.JobID)
		}
		return nil
	}}
	engine := NewPipelineEngine(&mockEngineStore{}, mq, slog.Default())
	cb := NewStepCallback(ms, engine, slog.Default())

	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-a", PipelineStepRunID: "sr-a", Status: domain.RunStateCompleted})
	require.NoError(
		t, err)
	require.True(t,
		counted,
	)
}

// A finished job run never moves again: the step's retry policy was spent inside the run, so a
// failed run fails its step.
func TestStepCallback_OnJobRunTerminal_FailedRunWithStepRetryPolicy_PIPE100(t *testing.T) {
	t.Parallel()
	pipelineFailed := 0
	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{
				ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Attempt: 1, Status: domain.StepRunning,
			}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "s1", OnFailure: domain.FailPipeline, RetryMaxAttempts: 3}}, nil
		},
		updateRunStatusFn: func(_ context.Context, _ string, from, to domain.RunStateName, _ map[string]any) error {
			require.Failf(t, "a finished run moved", "%s to %s", from, to)
			return nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, to domain.PipelineRunStatus, _ map[string]any) error {
			assert.Equal(t, domain.WfStatusFailed, to)
			pipelineFailed++
			return nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{{ID: "sr-1", StepRef: "s1", Status: domain.StepFailed}}, nil
		},
	}

	cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
	require.NoError(t, cb.OnJobRunTerminal(context.Background(), &domain.JobRun{
		ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateDeadLetter,
		FailureReason: domain.FailureReasonJobError, Error: "boom",
	}))
	assert.Equal(t, 1, pipelineFailed)
}

func TestStepCallback_skipDependentSteps(t *testing.T) {
	t.Parallel()
	t.Run("chain_A_B_C", func(t *testing.T) {
		t.Parallel()
		skipCalls := make(map[string]domain.StepRunStatus)
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{StepRef: "a"},
					{StepRef: "b", DependsOn: []string{"a"}},
					{StepRef: "c", DependsOn: []string{"b"}},
				}, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "sr-a", StepRef: "a", Status: domain.StepFailed},
					{ID: "sr-b", StepRef: "b", Status: domain.StepPending},
					{ID: "sr-c", StepRef: "c", Status: domain.StepPending},
				}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				skipCalls[id] = status
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		wc := buildWfCtx(
			&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1},
			[]domain.PipelineStep{
				{StepRef: "a"},
				{StepRef: "b", DependsOn: []string{"a"}},
				{StepRef: "c", DependsOn: []string{"b"}},
			},
		)
		require.NoError(
			t, cb.skipDependentSteps(context.
				Background(),
				"wr-1", wc,
				"a"))
		require.Len(t, skipCalls,
			2,
		)
		require.Equal(t,
			domain.StepSkipped,
			skipCalls["sr-b"],
		)
		require.Equal(t,
			domain.StepSkipped,
			skipCalls["sr-c"],
		)
	})

	t.Run("diamond_A_BC_D", func(t *testing.T) {
		t.Parallel()
		skipCalls := make(map[string]domain.StepRunStatus)
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{StepRef: "a"},
					{StepRef: "b", DependsOn: []string{"a"}},
					{StepRef: "c", DependsOn: []string{"a"}},
					{StepRef: "d", DependsOn: []string{"b", "c"}},
				}, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "sr-a", StepRef: "a", Status: domain.StepFailed},
					{ID: "sr-b", StepRef: "b", Status: domain.StepPending},
					{ID: "sr-c", StepRef: "c", Status: domain.StepPending},
					{ID: "sr-d", StepRef: "d", Status: domain.StepPending},
				}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				skipCalls[id] = status
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		wc := buildWfCtx(
			&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1},
			[]domain.PipelineStep{
				{StepRef: "a"},
				{StepRef: "b", DependsOn: []string{"a"}},
				{StepRef: "c", DependsOn: []string{"a"}},
				{StepRef: "d", DependsOn: []string{"b", "c"}},
			},
		)
		require.NoError(
			t, cb.skipDependentSteps(context.
				Background(),
				"wr-1", wc,
				"a"))
		require.Len(t, skipCalls,
			3,
		)

		for _, id := range []string{"sr-b", "sr-c", "sr-d"} {
			require.Equal(t,
				domain.StepSkipped,
				skipCalls[id])
		}
	})

	t.Run("leaf_node_no_dependents", func(t *testing.T) {
		t.Parallel()
		updateCalled := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{StepRef: "a"},
					{StepRef: "leaf", DependsOn: []string{"a"}},
				}, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "sr-a", StepRef: "a", Status: domain.StepFailed},
					{ID: "sr-leaf", StepRef: "leaf", Status: domain.StepPending},
				}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				updateCalled = true
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		// Fail "leaf" which has no dependents
		wc := buildWfCtx(
			&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1},
			[]domain.PipelineStep{
				{StepRef: "a"},
				{StepRef: "leaf", DependsOn: []string{"a"}},
			},
		)
		require.NoError(
			t, cb.skipDependentSteps(context.
				Background(),
				"wr-1", wc,
				"leaf"))
		require.False(t,
			updateCalled,
		)
	})

	t.Run("already_terminal_not_skipped", func(t *testing.T) {
		t.Parallel()
		skipCalls := make(map[string]domain.StepRunStatus)
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{StepRef: "a"},
					{StepRef: "b", DependsOn: []string{"a"}},
					{StepRef: "c", DependsOn: []string{"a"}},
				}, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "sr-a", StepRef: "a", Status: domain.StepFailed},
					{ID: "sr-b", StepRef: "b", Status: domain.StepCompleted},
					{ID: "sr-c", StepRef: "c", Status: domain.StepPending},
				}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				skipCalls[id] = status
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		wc := buildWfCtx(
			&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1},
			[]domain.PipelineStep{
				{StepRef: "a"},
				{StepRef: "b", DependsOn: []string{"a"}},
				{StepRef: "c", DependsOn: []string{"a"}},
			},
		)
		require.NoError(
			t, cb.skipDependentSteps(context.
				Background(),
				"wr-1", wc,
				"a"))
		require.Len(t, skipCalls,
			1,
		)

		if _, ok := skipCalls["sr-b"]; ok {
			require.Fail(t,

				"sr-b is already terminal and should not be skipped")
		}
		require.Equal(t,
			domain.StepSkipped,
			skipCalls["sr-c"],
		)
	})

	t.Run("skip_step_runs_by_refs_error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			skipStepRunsByRefsFn: func(_ context.Context, _ string, _ []string, _ time.Time) (int64, error) {
				return 0, errors.New("db down")
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		wc := buildWfCtx(
			&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1},
			[]domain.PipelineStep{{StepRef: "a"}, {StepRef: "b", DependsOn: []string{"a"}}},
		)
		err := cb.skipDependentSteps(context.Background(), "wr-1", wc, "a")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "skip step runs by refs",
		)
	})
}

func TestStepCallback_ApproveStep_PIPE115_PIPE116(t *testing.T) {
	t.Parallel()
	t.Run("empty_approver", func(t *testing.T) {
		t.Parallel()
		cb := NewStepCallback(&mockCallbackStore{getPipelineRunFn: defaultTestRun}, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ApproveStep(context.Background(), "wr-1", "s1", "")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "approver is required",
		)
	})

	t.Run("get_step_run_error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return nil, errors.New("db down")
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ApproveStep(context.Background(), "wr-1", "s1", "alice")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "get step run",
		)
	})

	t.Run("step_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return nil, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ApproveStep(context.Background(), "wr-1", "s1", "alice")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "step run not found",
		)
	})

	t.Run("step_already_terminal", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepCompleted}, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ApproveStep(context.Background(), "wr-1", "s1", "alice")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "already in terminal state",
		)
	})

	t.Run("approval_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepWaiting}, nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return nil, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ApproveStep(context.Background(), "wr-1", "s1", "alice")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "approval not found",
		)
	})

	t.Run("approval_already_approved", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepWaiting}, nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: "approved", Approvers: []string{"alice"}}, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ApproveStep(context.Background(), "wr-1", "s1", "alice")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "already approved",
		)
	})

	t.Run("unauthorized_approver", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepWaiting}, nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: "pending", Approvers: []string{"alice"}}, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ApproveStep(context.Background(), "wr-1", "s1", "bob")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "not allowed",
		)
	})

	t.Run("update_approval_error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepWaiting}, nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: "pending", Approvers: []string{"alice"}}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				return errors.New("db down")
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ApproveStep(context.Background(), "wr-1", "s1", "alice")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "update approval",
		)
	})

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		approvalUpdated := false
		stepCompleted := false
		var capturedAudit *domain.AuditEvent
		ms := &mockCallbackStore{
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepWaiting}, nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: "pending", Approvers: []string{"alice", "bob"}}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, id string, status string, approvedBy string, _ *time.Time, _ string) error {
				require.False(t,
					id != "apr-1" ||
						status !=
							"approved" ||
						approvedBy !=
							"alice",
				)

				approvalUpdated = true
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				if id == "sr-1" && status == domain.StepCompleted {
					stepCompleted = true
				}
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-1", StepRef: "s1", Status: domain.StepCompleted}}, nil
			},
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			createAuditEventFn: func(_ context.Context, ev *domain.AuditEvent) error {
				capturedAudit = ev
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ApproveStep(context.Background(), "wr-1", "s1", "alice")
		require.NoError(
			t, err)
		require.True(t,
			approvalUpdated,
		)
		require.True(t,
			stepCompleted,
		)
		require.NotNil(t,
			capturedAudit,
		)
		require.Equal(t,
			"pipeline.step.approved",
			capturedAudit.
				Action,
		)
		require.False(t,
			capturedAudit.
				ActorID != "alice" ||
				capturedAudit.
					ActorType !=
					"user",
		)
		require.False(t,
			capturedAudit.
				ResourceType !=
				"pipeline_step_approval" ||
				capturedAudit.
					ResourceID !=
					"apr-1")

		var details map[string]any
		require.NoError(
			t, json.Unmarshal(capturedAudit.
				Details,
				&details,
			))
		require.Equal(t,
			"approved",
			details["decision"])
		require.Equal(t,
			"sr-1", details["step_run_id"])
	})

	t.Run("WRK-265 an approval whose audit event is refused is refused too", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepWaiting}, nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: "pending", Approvers: []string{"alice"}}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-1", StepRef: "s1", Status: domain.StepCompleted}}, nil
			},
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			createAuditEventFn: func(_ context.Context, _ *domain.AuditEvent) error {
				return errors.New("audit down")
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.ErrorContains(t, cb.ApproveStep(context.Background(), "wr-1", "s1", "alice"), "audit down")
	})

	t.Run("cost gate timeout approvals are audited as system decisions", func(t *testing.T) {
		t.Parallel()
		var capturedAudit *domain.AuditEvent
		ms := &mockCallbackStore{
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepWaiting}, nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: "pending"}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-1", StepRef: "s1", Status: domain.StepCompleted}}, nil
			},
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			createAuditEventFn: func(_ context.Context, ev *domain.AuditEvent) error {
				capturedAudit = ev
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.ApproveStep(context.Background(),
				"wr-1",
				"s1", "system:cost-gate-timeout",
			))
		require.NotNil(t,
			capturedAudit,
		)
		require.False(t,
			capturedAudit.
				ActorID != "system:cost-gate-timeout" ||
				capturedAudit.
					ActorType !=
					"system",
		)
	})

	t.Run("success emits approval completed notification with approved decision", func(t *testing.T) {
		t.Parallel()
		var deliveries []*domain.NotificationDelivery
		ms := &mockCallbackStore{
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepWaiting}, nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: "pending", Approvers: []string{"alice"}}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-1", StepRef: "s1", Status: domain.StepCompleted}}, nil
			},
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
		}
		engineStore := &mockEngineStore{
			listEnabledNotificationChannelsFn: func(_ string) ([]domain.NotificationChannel, error) {
				return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
			},
			createNotificationDeliveryFn: func(d *domain.NotificationDelivery) error {
				deliveries = append(deliveries, d)
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(engineStore, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.ApproveStep(context.Background(),
				"wr-1",
				"s1", "alice",
			))
		require.Len(t, deliveries,

			1)
		require.Equal(t,
			domain.NotificationEventApprovalCompleted,

			deliveries[0].
				EventType,
		)

		var payload map[string]any
		require.NoError(
			t, json.Unmarshal(deliveries[0].Payload,
				&payload,
			))
		require.Equal(t,
			"approved",
			payload["decision"])
		require.Equal(t,
			"alice", payload["approved_by"])

		if _, ok := payload["approved_at"]; !ok {
			require.Fail(t,

				"expected approved_at in payload")
		}
	})
}

func TestStepCallback_SkipStep_PIPE123(t *testing.T) {
	t.Parallel()
	t.Run("step in pending status succeeds", func(t *testing.T) {
		t.Parallel()
		updated := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}, {StepRef: "child", DependsOn: []string{"s1"}}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
				require.False(t,
					pipelineRunID !=
						"wr-1" ||
						stepRef !=
							"s1")

				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: pipelineRunID, StepRef: stepRef, Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
				require.False(t,
					id != "sr-1" ||
						status != domain.
							StepSkipped,
				)

				if _, ok := fields["finished_at"]; !ok {
					require.Failf(t, "test failure",

						"expected finished_at field, got %+v", fields)
				}
				require.Equal(t,
					"manual",
					fields["error"])

				updated = true
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-child", StepRef: "child", Status: domain.StepWaiting}}, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "manual",
				""))
		require.True(t,
			updated)
	})

	t.Run("step in waiting status succeeds", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}, {StepRef: "child", DependsOn: []string{"s1"}}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepWaiting}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, status domain.StepRunStatus, _ map[string]any) error {
				require.Equal(t,
					domain.StepSkipped,
					status)

				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-child", StepRef: "child", Status: domain.StepWaiting}}, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "", "",
			))
	})

	t.Run("step in running status returns error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepRunning}, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.SkipStep(context.Background(), "wr-1", "s1", "", "")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "cannot skip step in running status",
		)
	})

	t.Run("step in completed status returns error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepCompleted}, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.SkipStep(context.Background(), "wr-1", "s1", "", "")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "cannot skip step in completed status",
		)
	})

	t.Run("skip step with pending approval rejects the approval", func(t *testing.T) {
		t.Parallel()
		var approvalUpdateArgs struct {
			id, status, approvedBy, errMsg string
			approvedAt                     *time.Time
		}
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: domain.ApprovalStatusPending}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, id, status, approvedBy string, approvedAt *time.Time, errMsg string) error {
				approvalUpdateArgs.id = id
				approvalUpdateArgs.status = status
				approvalUpdateArgs.approvedBy = approvedBy
				approvalUpdateArgs.approvedAt = approvedAt
				approvalUpdateArgs.errMsg = errMsg
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "rejected by admin",

				"user_admin",
			))
		require.Equal(t,
			"apr-1", approvalUpdateArgs.
				id)
		require.Equal(t,
			domain.ApprovalStatusRejected,

			approvalUpdateArgs.
				status,
		)
		require.Equal(t,
			"user_admin",
			approvalUpdateArgs.
				approvedBy,
		)
		require.NotNil(t,
			approvalUpdateArgs.
				approvedAt,
		)
		require.Equal(t,
			"rejected by admin",
			approvalUpdateArgs.
				errMsg,
		)
	})

	t.Run("skip step with pending approval and empty reason", func(t *testing.T) {
		t.Parallel()
		updateCalled := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: domain.ApprovalStatusPending}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, errMsg string) error {
				updateCalled = true
				require.Empty(t,
					errMsg,
				)

				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "", "",
			))
		require.True(t,
			updateCalled,
		)
	})

	t.Run("skip step with pending approval: approval update fails returns error", func(t *testing.T) {
		t.Parallel()
		stepUpdated := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				stepUpdated = true
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: domain.ApprovalStatusPending}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				return errors.New("db down")
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.SkipStep(context.Background(), "wr-1", "s1", "reason", "")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "reject approval on skip",
		)
		require.False(t,
			stepUpdated,
		)
	})

	t.Run("skip step with pending approval: approval lookup failure aborts skip", func(t *testing.T) {
		t.Parallel()
		updateCalled := false
		stepUpdated := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				stepUpdated = true
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return nil, errors.New("db error")
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				updateCalled = true
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.SkipStep(context.Background(), "wr-1", "s1", "reason", "")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "get pipeline step approval",
		)
		require.False(t,
			updateCalled,
		)
		require.False(t,
			stepUpdated,
		)
	})

	t.Run("skip step without approval skips normally", func(t *testing.T) {
		t.Parallel()
		updateCalled := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return nil, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				updateCalled = true
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "manual",
				""))
		require.False(t,
			updateCalled,
		)
	})

	t.Run("skip step with already-approved approval does not re-reject", func(t *testing.T) {
		t.Parallel()
		updateCalled := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: domain.ApprovalStatusApproved}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				updateCalled = true
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "manual",
				""))
		require.False(t,
			updateCalled,
		)
	})

	t.Run("skip step with already-rejected approval does not double-reject", func(t *testing.T) {
		t.Parallel()
		updateCalled := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: domain.ApprovalStatusRejected}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				updateCalled = true
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "manual",
				""))
		require.False(t,
			updateCalled,
		)
	})

	t.Run("skip step with pending approval emits rejection notification", func(t *testing.T) {
		t.Parallel()
		var deliveries []*domain.NotificationDelivery
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: domain.ApprovalStatusPending}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}

		engineStore := &mockEngineStore{
			listEnabledNotificationChannelsFn: func(_ string) ([]domain.NotificationChannel, error) {
				return []domain.NotificationChannel{{ID: "ch-1", ProjectID: "proj-1"}}, nil
			},
			createNotificationDeliveryFn: func(d *domain.NotificationDelivery) error {
				deliveries = append(deliveries, d)
				return nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(engineStore, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "rejected by admin",

				"user_admin",
			))
		require.Len(t, deliveries,

			1)
		assert.Equal(t,
			domain.NotificationEventApprovalCompleted,

			deliveries[0].
				EventType)

		var payload map[string]any
		require.NoError(
			t, json.Unmarshal(deliveries[0].Payload,
				&payload,
			))
		require.Equal(t,
			"rejected",
			payload["decision"])
		assert.Equal(t,
			"user_admin",
			payload["rejected_by"])

		if _, ok := payload["rejected_at"]; !ok {
			require.Fail(t,

				"expected rejected_at in payload")
		}
		assert.Equal(t,
			"rejected by admin",
			payload["reason"],
		)
	})

	t.Run("skip step emits approval rejection audit event", func(t *testing.T) {
		t.Parallel()
		var capturedAudit *domain.AuditEvent
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: domain.ApprovalStatusPending}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				return nil
			},
			createAuditEventFn: func(_ context.Context, ev *domain.AuditEvent) error {
				capturedAudit = ev
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "rejected by admin",

				"user_admin",
			))
		require.NotNil(t,
			capturedAudit,
		)
		require.Equal(t,
			"pipeline.step.rejected",
			capturedAudit.
				Action,
		)
		require.False(t,
			capturedAudit.
				ActorID != "user_admin" ||
				capturedAudit.
					ActorType !=
					"user")

		var details map[string]any
		require.NoError(
			t, json.Unmarshal(capturedAudit.
				Details,
				&details,
			))
		require.Equal(t,
			"rejected",
			details["decision"])
		require.Equal(t,
			"rejected by admin",
			details["reason"])
	})

	t.Run("skip step falls back to skip actor on reject persistence", func(t *testing.T) {
		t.Parallel()
		var approvedBy string
		var approvedAt *time.Time
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: domain.ApprovalStatusPending}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, incomingApprovedBy string, incomingApprovedAt *time.Time, _ string) error {
				approvedBy = incomingApprovedBy
				approvedAt = incomingApprovedAt
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.SkipStep(context.Background(), "wr-1",

				"s1", "", "",
			))
		require.Equal(t,
			"skip", approvedBy,
		)
		require.NotNil(t,
			approvedAt,
		)
	})

	t.Run("WRK-265 a rejection whose audit event is refused is refused too", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "apr-1", Status: domain.ApprovalStatusPending}, nil
			},
			updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
				return nil
			},
			createAuditEventFn: func(_ context.Context, _ *domain.AuditEvent) error {
				return errors.New("audit down")
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.ErrorContains(t, cb.SkipStep(context.Background(), "wr-1", "s1", "manual", "user_admin"), "audit down")
	})
}

func TestStepCallback_ForceCompleteStep_PIPE134(t *testing.T) {
	t.Parallel()
	t.Run("step in pending status succeeds", func(t *testing.T) {
		t.Parallel()
		updated := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}, {StepRef: "child", DependsOn: []string{"s1"}}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
				require.False(t,
					pipelineRunID !=
						"wr-1" ||
						stepRef !=
							"s1")

				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: pipelineRunID, StepRef: stepRef, Status: domain.StepPending}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
				require.False(t,
					id != "sr-1" ||
						status != domain.
							StepCompleted,
				)

				if _, ok := fields["finished_at"]; !ok {
					require.Failf(t, "test failure",

						"expected finished_at field, got %+v", fields)
				}
				require.Equal(t,
					`{"ok":true}`,
					string(fields["output"].(json.
						RawMessage),
					))

				updated = true
				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-child", StepRef: "child", Status: domain.StepWaiting}}, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.ForceCompleteStep(context.
				Background(),
				"wr-1", "s1",
				json.RawMessage(`{"ok":true}`)))
		require.True(t,
			updated)
	})

	t.Run("step in waiting status succeeds", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "s1"}, {StepRef: "child", DependsOn: []string{"s1"}}}, nil
			},
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepWaiting}, nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, status domain.StepRunStatus, _ map[string]any) error {
				require.Equal(t,
					domain.StepCompleted,
					status,
				)

				return nil
			},
			incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
				return nil, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-child", StepRef: "child", Status: domain.StepWaiting}}, nil
			},
		}

		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		require.NoError(
			t, cb.ForceCompleteStep(context.
				Background(),
				"wr-1", "s1",
				nil))
	})

	t.Run("step in running status returns error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepRunning}, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ForceCompleteStep(context.Background(), "wr-1", "s1", nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "cannot force-complete step in running status",
		)
	})

	t.Run("step in completed status returns error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: defaultTestRun,
			getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", Status: domain.StepCompleted}, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ForceCompleteStep(context.Background(), "wr-1", "s1", nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "cannot force-complete step in completed status",
		)
	})
}

func TestStepCallback_ResumePipelineRun(t *testing.T) {
	t.Parallel()
	t.Run("pipeline_run_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ResumePipelineRun(context.Background(), "wr-1")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "pipeline run not found",
		)
	})

	t.Run("pipeline_run_not_paused", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", Status: domain.WfStatusRunning}, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ResumePipelineRun(context.Background(), "wr-1")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "not paused",
		)
	})

	t.Run("get_pipeline_run_error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, errors.New("db down")
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ResumePipelineRun(context.Background(), "wr-1")
		require.ErrorContains(t, err, "db down")
	})

	t.Run("update_pipeline_run_status_error", func(t *testing.T) {
		t.Parallel()
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return errors.New("db down")
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
		err := cb.ResumePipelineRun(context.Background(), "wr-1")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "resume pipeline run",
		)
	})

	t.Run("resume_requeues_on_the_queue", func(t *testing.T) {
		t.Parallel()
		var queueRequeueCalled bool
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, Status: domain.WfStatusPaused}, nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
		}
		mq := &mockEngineQueue{
			requeuePausedRunsFn: func(_ context.Context, pipelineRunID string) (int64, error) {
				require.Equal(t,
					"wr-1", pipelineRunID,
				)

				queueRequeueCalled = true
				return 2, nil
			},
		}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, mq, slog.Default()), slog.Default())
		require.NoError(
			t, cb.ResumePipelineRun(context.
				Background(),
				"wr-1"))
		require.True(t,
			queueRequeueCalled,
		)
	})

	t.Run("success_starts_ready_steps", func(t *testing.T) {
		t.Parallel()
		enqueueCalled := false
		engStepUpdated := false
		engStore := &mockEngineStore{
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				if id == "sr-root" && status == domain.StepRunning {
					engStepUpdated = true
				}
				return nil
			},
		}
		mq := &mockEngineQueue{
			enqueueFn: func(_ context.Context, run *domain.JobRun) error {
				run.ID = "jr-1"
				require.Equal(t,
					"job-root",
					run.JobID)

				enqueueCalled = true
				return nil
			},
		}
		status := domain.WfStatusPaused
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, ProjectID: "proj-1", Status: status}, nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, to domain.PipelineRunStatus, _ map[string]any) error {
				status = to
				return nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "step-root", StepRef: "root", JobID: "job-root"}}, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-root", StepRef: "root", PipelineStepID: "step-root", Status: domain.StepPending, DepsCompleted: 0, DepsRequired: 0}}, nil
			},
		}
		engine := NewPipelineEngine(engStore, mq, slog.Default())
		cb := NewStepCallback(ms, engine, slog.Default())
		err := cb.ResumePipelineRun(context.Background(), "wr-1")
		require.NoError(
			t, err)
		require.True(t,
			enqueueCalled,
		)
		require.True(t,
			engStepUpdated,
		)
	})

	t.Run("skips_terminal_steps", func(t *testing.T) {
		t.Parallel()
		enqueueCalled := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, Status: domain.WfStatusPaused}, nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "step-a", StepRef: "a", JobID: "job-a"}}, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-a", StepRef: "a", Status: domain.StepCompleted, DepsCompleted: 0, DepsRequired: 0}}, nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueueCalled = true
			return nil
		}}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, mq, slog.Default()), slog.Default())
		err := cb.ResumePipelineRun(context.Background(), "wr-1")
		require.NoError(
			t, err)
		require.False(t,
			enqueueCalled,
		)
	})

	t.Run("skips_deps_not_met", func(t *testing.T) {
		t.Parallel()
		enqueueCalled := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, Status: domain.WfStatusPaused}, nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "step-b", StepRef: "b", JobID: "job-b", DependsOn: []string{"a"}}}, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{{ID: "sr-b", StepRef: "b", Status: domain.StepPending, DepsCompleted: 0, DepsRequired: 1}}, nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueueCalled = true
			return nil
		}}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, mq, slog.Default()), slog.Default())
		err := cb.ResumePipelineRun(context.Background(), "wr-1")
		require.NoError(
			t, err)
		require.False(t,
			enqueueCalled,
		)
	})

	t.Run("respects_max_parallel_steps", func(t *testing.T) {
		t.Parallel()
		enqueueCalled := false
		ms := &mockCallbackStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, MaxParallelSteps: 1, Status: domain.WfStatusPaused}, nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "step-a", StepRef: "a", JobID: "job-a"},
					{ID: "step-b", StepRef: "b", JobID: "job-b"},
				}, nil
			},
			listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "sr-a", StepRef: "a", Status: domain.StepRunning, DepsCompleted: 0, DepsRequired: 0},
					{ID: "sr-b", StepRef: "b", Status: domain.StepPending, DepsCompleted: 0, DepsRequired: 0},
				}, nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			enqueueCalled = true
			return nil
		}}
		cb := NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, mq, slog.Default()), slog.Default())
		err := cb.ResumePipelineRun(context.Background(), "wr-1")
		require.NoError(
			t, err)
		require.False(t,
			enqueueCalled,
		)
	})
}

func TestStepCallback_FanInStartsWaitingRootsWithoutDependents(t *testing.T) {
	t.Parallel()

	enqueueCalled := false
	stepRunningUpdated := false
	ms := &mockCallbackStore{
		incrementStepDepsFn: func(_ context.Context, pipelineRunID, completedStepRef string) ([]depResult, error) {
			require.False(t,
				pipelineRunID !=
					"wr-1" ||
					completedStepRef !=
						"a")

			return nil, nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			require.Equal(t,
				"wr-1", id,
			)

			return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
			require.False(t,
				pipelineID !=
					"wf-1" || version !=
					1)

			return []domain.PipelineStep{
				{ID: "step-a", StepRef: "a", JobID: "job-a", ConcurrencyKey: "db"},
				{ID: "step-b", StepRef: "b", JobID: "job-b", ConcurrencyKey: "db"},
			}, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, pipelineRunID string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			require.Equal(t,
				"wr-1", pipelineRunID,
			)

			return []domain.PipelineStepRun{
				{ID: "sr-a", PipelineRunID: "wr-1", PipelineStepID: "step-a", StepRef: "a", Status: domain.StepCompleted, DepsCompleted: 0, DepsRequired: 0},
				{ID: "sr-b", PipelineRunID: "wr-1", PipelineStepID: "step-b", StepRef: "b", Status: domain.StepWaiting, DepsCompleted: 0, DepsRequired: 0},
			}, nil
		},
	}
	engStore := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			if id == "sr-b" && status == domain.StepRunning {
				stepRunningUpdated = true
			}
			return nil
		},
	}
	mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		enqueueCalled = true
		run.ID = "jr-b"
		require.False(t,
			run.JobID !=
				"job-b" || run.
				PipelineStepRunID !=
				"sr-b")

		return nil
	}}

	cb := NewStepCallback(ms, NewPipelineEngine(engStore, mq, slog.Default()), slog.Default())
	wc := buildWfCtx(
		&domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1, ProjectID: "proj-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{
			{ID: "step-a", StepRef: "a", JobID: "job-a", ConcurrencyKey: "db"},
			{ID: "step-b", StepRef: "b", JobID: "job-b", ConcurrencyKey: "db"},
		},
	)
	err := cb.fanInAndStartReadyChildren(context.Background(), &domain.PipelineStepRun{ID: "sr-a", PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepCompleted}, wc, false)
	require.NoError(
		t, err)
	require.True(t,
		enqueueCalled,
	)
	require.True(t,
		stepRunningUpdated,
	)
}

func TestRetryPipelineRun(t *testing.T) {
	t.Parallel()
	// Helper: build a standard 3-step DAG (a -> b -> c) for retry tests.
	buildSteps := func() []domain.PipelineStep {
		return []domain.PipelineStep{
			{ID: "step-a", JobID: "job-a", StepRef: "a"},
			{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
			{ID: "step-c", JobID: "job-c", StepRef: "c", DependsOn: []string{"b"}},
		}
	}

	t.Run("retry from failed step b in a->b->c DAG", func(t *testing.T) {
		t.Parallel()
		stepRunsCreated := make(map[string]*domain.PipelineStepRun)
		enqueuedJobs := make([]string, 0)
		steps := buildSteps()

		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID:              "orig-run-1",
					PipelineID:      "wf-1",
					ProjectID:       "proj-1",
					Status:          domain.WfStatusFailed,
					TriggeredBy:     domain.TriggerManual,
					PipelineVersion: 1,
					Payload:         json.RawMessage(`{"input":"data"}`),
				}, nil
			},
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf-1", ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return steps, nil
			},
			listStepRunsByPipelineRunFn: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "orig-sr-a", StepRef: "a", Status: domain.StepCompleted, Output: json.RawMessage(`{"result":"ok"}`)},
					{ID: "orig-sr-b", StepRef: "b", Status: domain.StepFailed, Error: "timeout"},
					{ID: "orig-sr-c", StepRef: "c", Status: domain.StepCanceled},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "retry-run-1"
				require.Equal(t,
					"orig-run-1",
					run.RetryOfRunID,
				)
				require.Equal(t,
					domain.TriggerRetry,
					run.TriggeredBy,
				)

				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "retry-sr-" + sr.StepRef
				stepRunsCreated[sr.StepRef] = sr
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
				return map[string]json.RawMessage{"a": json.RawMessage(`{"result":"ok"}`)}, nil
			},
		}

		mq := &mockEngineQueue{
			enqueueFn: func(_ context.Context, run *domain.JobRun) error {
				enqueuedJobs = append(enqueuedJobs, run.JobID)
				run.ID = "job-run-" + run.JobID
				return nil
			},
		}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		newRun, err := engine.RetryPipelineRun(context.Background(), "orig-run-1")
		require.NoError(
			t, err)
		require.Equal(t,
			"retry-run-1",
			newRun.ID)
		require.Equal(t,
			domain.WfStatusRunning,
			newRun.
				Status,
		)
		require.Equal(t,
			"orig-run-1",
			newRun.RetryOfRunID,
		)

		// Verify retry run properties.

		// Step a should be pre-completed (copied from original).
		if sr, ok := stepRunsCreated["a"]; !ok {
			require.Fail(t,

				"step run 'a' not created")
		} else {
			require.Equal(t,
				domain.StepCompleted,
				sr.Status,
			)
			require.JSONEq(t,
				`{"result":"ok"}`,
				string(sr.Output))
		}

		// Step b should be fresh (was failed, now re-executed).
		if sr, ok := stepRunsCreated["b"]; !ok {
			require.Fail(t,

				"step run 'b' not created")
		} else if sr.DepsCompleted != 1 || sr.DepsRequired != 1 {
			require.Failf(t, "test failure",

				// Step b deps are all complete (a is pre-completed), so it should be started.
				"step b deps: completed=%d required=%d, want 1/1", sr.DepsCompleted, sr.DepsRequired)
		}

		// Step c should be waiting (its dep b was not completed in original).
		if sr, ok := stepRunsCreated["c"]; !ok {
			require.Fail(t,

				"step run 'c' not created")
		} else if sr.Status != domain.StepWaiting {
			require.Failf(t, "test failure",

				"step c status = %q, want waiting", sr.Status)
		}
		require.False(t,
			len(enqueuedJobs) != 1 || enqueuedJobs[0] !=
				"job-b")

		// Only job-b should be enqueued (step a pre-completed, step c waiting).
	})

	t.Run("cannot retry non-terminal run", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "run-1", Status: domain.WfStatusRunning}, nil
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.RetryPipelineRun(context.Background(), "run-1")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "must be terminal",
		)
	})

	t.Run("cannot retry when pipeline is disabled", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ProjectID: "proj-1",
					ID:        "run-1", PipelineID: "wf-1", Status: domain.WfStatusFailed, PipelineVersion: 1,
				}, nil
			},
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf-1", Enabled: false}, nil
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.RetryPipelineRun(context.Background(), "run-1")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "disabled")
	})

	t.Run("retry run not found", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, nil
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.RetryPipelineRun(context.Background(), "no-such-run")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "not found")
	})

	t.Run("retry all-completed run starts no step", func(t *testing.T) {
		t.Parallel()
		// Every step of the original completed, so the retry keeps them all.
		stepRunsCreated := make(map[string]*domain.PipelineStepRun)
		enqueueCount := 0

		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID: "orig-run", PipelineID: "wf-1", ProjectID: "proj-1",
					Status: domain.WfStatusCompleted, PipelineVersion: 1,
				}, nil
			},
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "step-a", JobID: "job-a", StepRef: "a"},
					{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
				}, nil
			},
			listStepRunsByPipelineRunFn: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "orig-sr-a", StepRef: "a", Status: domain.StepCompleted, Output: json.RawMessage(`{"x":1}`)},
					{ID: "orig-sr-b", StepRef: "b", Status: domain.StepCompleted, Output: json.RawMessage(`{"y":2}`)},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "retry-run"
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "retry-sr-" + sr.StepRef
				stepRunsCreated[sr.StepRef] = sr
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
				return nil, nil
			},
		}

		mq := &mockEngineQueue{
			enqueueFn: func(_ context.Context, run *domain.JobRun) error {
				enqueueCount++
				run.ID = "job-run-" + run.JobID
				return nil
			},
		}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		newRun, err := engine.RetryPipelineRun(context.Background(), "orig-run")
		require.NoError(
			t, err)
		require.Equal(t,
			"retry-run",
			newRun.ID)

		// All steps completed in original: both should be pre-completed.
		for _, ref := range []string{"a", "b"} {
			sr, ok := stepRunsCreated[ref]
			require.True(t,
				ok)
			require.Equal(t,
				domain.StepCompleted,
				sr.Status,
			)
		}
		require.Equal(t, 0, enqueueCount)

		// No new jobs should be enqueued since all steps were pre-completed.
	})

	t.Run("retry respects max parallel steps", func(t *testing.T) {
		t.Parallel()
		enqueueCount := 0
		stepRunsCreated := make(map[string]*domain.PipelineStepRun)

		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID: "orig-run", PipelineID: "wf-1", ProjectID: "proj-1",
					Status: domain.WfStatusFailed, PipelineVersion: 1,
					MaxParallelSteps: 1,
				}, nil
			},
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				// Two independent root steps (no deps on each other).
				return []domain.PipelineStep{
					{ID: "step-x", JobID: "job-x", StepRef: "x"},
					{ID: "step-y", JobID: "job-y", StepRef: "y"},
				}, nil
			},
			listStepRunsByPipelineRunFn: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "orig-sr-x", StepRef: "x", Status: domain.StepFailed},
					{ID: "orig-sr-y", StepRef: "y", Status: domain.StepCanceled},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "retry-run"
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "retry-sr-" + sr.StepRef
				stepRunsCreated[sr.StepRef] = sr
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
				return nil, nil
			},
		}

		mq := &mockEngineQueue{
			enqueueFn: func(_ context.Context, run *domain.JobRun) error {
				enqueueCount++
				run.ID = "job-run-" + run.JobID
				return nil
			},
		}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		newRun, err := engine.RetryPipelineRun(context.Background(), "orig-run")
		require.NoError(
			t, err)
		require.NotNil(t,
			newRun)
		require.Equal(t, 1, enqueueCount)

		// With max_parallel_steps=1, only 1 step should be enqueued.
	})

	t.Run("retry with timeout sets expires_at", func(t *testing.T) {
		t.Parallel()
		var createdRun *domain.PipelineRun
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID: "orig-run", PipelineID: "wf-1", ProjectID: "proj-1",
					Status: domain.WfStatusTimedOut, PipelineVersion: 1,
				}, nil
			},
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf-1", Enabled: true, Version: 1, TimeoutSecs: 300}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "step-a", JobID: "job-a", StepRef: "a"},
				}, nil
			},
			listStepRunsByPipelineRunFn: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "orig-sr-a", StepRef: "a", Status: domain.StepFailed},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "retry-run"
				createdRun = run
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "retry-sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
				return nil, nil
			},
		}

		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-1"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.RetryPipelineRun(context.Background(), "orig-run")
		require.NoError(
			t, err)
		require.False(t,
			createdRun ==
				nil || createdRun.
				ExpiresAt ==
				nil)
	})

	t.Run("retry preserves original payload", func(t *testing.T) {
		t.Parallel()
		var capturedPayload json.RawMessage
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID: "orig-run", PipelineID: "wf-1", ProjectID: "proj-1",
					Status: domain.WfStatusFailed, PipelineVersion: 1,
					Payload: json.RawMessage(`{"env":"prod","batch_id":42}`),
				}, nil
			},
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "step-a", JobID: "job-a", StepRef: "a"},
				}, nil
			},
			listStepRunsByPipelineRunFn: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "orig-sr-a", StepRef: "a", Status: domain.StepFailed},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "retry-run"
				capturedPayload = run.Payload
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "retry-sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
				return nil, nil
			},
		}

		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-1"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.RetryPipelineRun(context.Background(), "orig-run")
		require.NoError(
			t, err)
		require.JSONEq(t,
			`{"env":"prod","batch_id":42}`,

			string(capturedPayload))
	})

	t.Run("retry canceled run with all steps completed", func(t *testing.T) {
		t.Parallel()
		stepRunsCreated := make(map[string]*domain.PipelineStepRun)
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID: "orig-run", PipelineID: "wf-1", ProjectID: "proj-1",
					Status: domain.WfStatusCanceled, PipelineVersion: 1,
				}, nil
			},
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "step-a", JobID: "job-a", StepRef: "a"},
				}, nil
			},
			listStepRunsByPipelineRunFn: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					// Canceled run but step completed before cancellation
					{ID: "orig-sr-a", StepRef: "a", Status: domain.StepCompleted, Output: json.RawMessage(`{"v":1}`)},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "retry-run"
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "retry-sr-" + sr.StepRef
				stepRunsCreated[sr.StepRef] = sr
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
				return nil, nil
			},
		}

		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-1"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		newRun, err := engine.RetryPipelineRun(context.Background(), "orig-run")
		require.NoError(
			t, err)
		require.NotNil(t,
			newRun)

		// Step a was completed, so should be pre-completed.
		if sr, ok := stepRunsCreated["a"]; !ok {
			require.Fail(t,

				"step a not created")
		} else if sr.Status != domain.StepCompleted {
			require.Failf(t, "test failure",

				"step a status = %q, want completed", sr.Status)
		}
	})

	t.Run("retry store error on get pipeline run", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, errors.New("database connection error")
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.RetryPipelineRun(context.Background(), "run-1")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "database connection error",
		)
	})

	t.Run("retry with fan-out DAG: a->{b,c} where c failed", func(t *testing.T) {
		t.Parallel()
		stepRunsCreated := make(map[string]*domain.PipelineStepRun)
		enqueuedJobs := make([]string, 0)

		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID: "orig-run", PipelineID: "wf-1", ProjectID: "proj-1",
					Status: domain.WfStatusFailed, PipelineVersion: 1,
				}, nil
			},
			getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: "wf-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "step-a", JobID: "job-a", StepRef: "a"},
					{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
					{ID: "step-c", JobID: "job-c", StepRef: "c", DependsOn: []string{"a"}},
				}, nil
			},
			listStepRunsByPipelineRunFn: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return []domain.PipelineStepRun{
					{ID: "orig-sr-a", StepRef: "a", Status: domain.StepCompleted, Output: json.RawMessage(`{"a":1}`)},
					{ID: "orig-sr-b", StepRef: "b", Status: domain.StepCompleted, Output: json.RawMessage(`{"b":2}`)},
					{ID: "orig-sr-c", StepRef: "c", Status: domain.StepFailed, Error: "oom"},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "retry-run"
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "retry-sr-" + sr.StepRef
				stepRunsCreated[sr.StepRef] = sr
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
				return map[string]json.RawMessage{"a": json.RawMessage(`{"a":1}`)}, nil
			},
		}

		mq := &mockEngineQueue{
			enqueueFn: func(_ context.Context, run *domain.JobRun) error {
				enqueuedJobs = append(enqueuedJobs, run.JobID)
				run.ID = "job-run-" + run.JobID
				return nil
			},
		}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.RetryPipelineRun(context.Background(), "orig-run")
		require.NoError(
			t, err)
		require.Equal(t,
			domain.StepCompleted,
			stepRunsCreated["a"].Status,
		)
		require.Equal(t,
			domain.StepCompleted,
			stepRunsCreated["b"].Status,
		)
		require.False(t,
			len(enqueuedJobs) != 1 || enqueuedJobs[0] !=
				"job-c")

		// Step a: pre-completed. Step b: pre-completed. Step c: re-executed.

		// Only step c should be enqueued.
	})
}

func TestTriggerSubPipeline_PIPE142(t *testing.T) {
	t.Parallel()
	t.Run("happy path triggers child pipeline", func(t *testing.T) {
		t.Parallel()
		var createdRun *domain.PipelineRun
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "step-a", JobID: "job-a", StepRef: "a"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "child-run-1"
				createdRun = run
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-1"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		wfRun, err := engine.TriggerSubPipeline(context.Background(), "wf-child", "proj-1", json.RawMessage(`{"from":"parent"}`), domain.TriggerPipeline, "parent-run-1", "")
		require.NoError(
			t, err)
		require.False(t,
			wfRun == nil ||
				wfRun.ID !=
					"child-run-1",
		)
		require.NotNil(t,
			createdRun,
		)
		require.Equal(t,
			"parent-run-1",
			createdRun.
				ParentPipelineRunID,
		)
	})

	t.Run("inherits project ID from parent", func(t *testing.T) {
		t.Parallel()
		parentRun := &domain.PipelineRun{ID: "parent-run-1", ProjectID: "proj-parent"}
		var createdRun *domain.PipelineRun

		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: parentRun.ProjectID, Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "step-a", JobID: "job-a", StepRef: "a"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "child-run-2"
				createdRun = run
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-1"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.TriggerSubPipeline(context.Background(), "wf-child", parentRun.ProjectID, json.RawMessage(`{"from":"parent"}`), domain.TriggerPipeline, parentRun.ID, "")
		require.NoError(
			t, err)
		require.NotNil(t,
			createdRun,
		)
		require.Equal(t,
			parentRun.
				ProjectID, createdRun.
				ProjectID,
		)
	})
}

func TestStartSubPipelineStep_PIPE144(t *testing.T) {
	t.Parallel()
	t.Run("triggers sub-pipeline and sets step running", func(t *testing.T) {
		t.Parallel()
		stepRunningUpdated := false
		var parentRunID string
		childTriggered := false

		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				switch id {
				case "wf-parent":
					return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
				case "wf-child":
					return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
				default:
					return nil, nil
				}
			},
			listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
				if pipelineID == "wf-parent" {
					return []domain.PipelineStep{{
						ID:            "step-sub",
						StepRef:       "sub",
						StepType:      domain.PipelineStepTypeSubPipeline,
						SubPipelineID: "wf-child",
					}}, nil
				}
				return []domain.PipelineStep{{ID: "step-child", JobID: "job-child", StepRef: "child-root"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				if run.PipelineID == "wf-parent" {
					run.ID = "wr-parent"
					parentRunID = run.ID
					return nil
				}
				if run.PipelineID == "wf-child" {
					run.ID = "wr-child"
					if run.ParentPipelineRunID == parentRunID {
						childTriggered = true
					}
					return nil
				}
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef + "-" + sr.PipelineRunID
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
				if strings.Contains(id, "sr-sub-") && status == domain.StepRunning {
					stepRunningUpdated = true
				}
				return nil
			},
		}

		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-child"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf-parent", "proj-1", json.RawMessage(`{"hello":"world"}`), "manual", nil, nil)
		require.NoError(
			t, err)
		require.True(t,
			stepRunningUpdated,
		)
		require.True(t,
			childTriggered,
		)
	})

	t.Run("fails when nesting depth exceeded", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
				if pipelineID == "wf-parent" {
					return []domain.PipelineStep{{
						ID:              "step-sub",
						StepRef:         "sub",
						StepType:        domain.PipelineStepTypeSubPipeline,
						SubPipelineID:   "wf-child",
						MaxNestingDepth: 1,
					}}, nil
				}
				return []domain.PipelineStep{{ID: "step-child", JobID: "job-child", StepRef: "child-root"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-" + run.PipelineID
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				if id == "ancestor-run" {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "ancestor-run", ParentPipelineRunID: ""}, nil
				}
				return nil, nil
			},
		}

		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerSubPipeline(context.Background(), "wf-parent", "proj-1", nil, domain.TriggerPipeline, "ancestor-run", "")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "nesting depth",
		)
	})

	t.Run("fails when sub-pipeline is disabled", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				if id == "wf-parent" {
					return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
				}
				if id == "wf-child" {
					return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: false, Version: 1}, nil
				}
				return nil, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
				if pipelineID == "wf-parent" {
					return []domain.PipelineStep{{
						ID:            "step-sub",
						StepRef:       "sub",
						StepType:      domain.PipelineStepTypeSubPipeline,
						SubPipelineID: "wf-child",
					}}, nil
				}
				return []domain.PipelineStep{{ID: "step-child", JobID: "job-child", StepRef: "child-root"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-" + run.PipelineID
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
		}

		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf-parent", "proj-1", nil, domain.TriggerPipeline, nil, nil)
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "disabled")
	})
}

func TestGetNestingDepth(t *testing.T) {
	t.Parallel()
	t.Run("depth 0 for root pipeline", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
				if pipelineID == "wf-parent" {
					return []domain.PipelineStep{{
						ID:              "step-sub",
						StepRef:         "sub",
						StepType:        domain.PipelineStepTypeSubPipeline,
						SubPipelineID:   "wf-child",
						MaxNestingDepth: 2,
					}}, nil
				}
				return []domain.PipelineStep{{ID: "step-child", JobID: "job-child", StepRef: "child-root"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-" + run.PipelineID
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-1"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.TriggerPipeline(context.Background(), "wf-parent", "proj-1", nil, domain.TriggerPipeline, nil, nil)
		require.NoError(
			t, err)
	})

	t.Run("depth 1 for single parent", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
				if pipelineID == "wf-parent" {
					return []domain.PipelineStep{{
						ID:              "step-sub",
						StepRef:         "sub",
						StepType:        domain.PipelineStepTypeSubPipeline,
						SubPipelineID:   "wf-child",
						MaxNestingDepth: 2,
					}}, nil
				}
				return []domain.PipelineStep{{ID: "step-child", JobID: "job-child", StepRef: "child-root"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-" + run.PipelineID
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				if id == "p1" {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "p1", ParentPipelineRunID: ""}, nil
				}
				return nil, nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-1"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.TriggerSubPipeline(context.Background(), "wf-parent", "proj-1", nil, domain.TriggerPipeline, "p1", "")
		require.NoError(
			t, err)
	})

	t.Run("depth 2 for nested chain", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
				if pipelineID == "wf-parent" {
					return []domain.PipelineStep{{
						ID:              "step-sub",
						StepRef:         "sub",
						StepType:        domain.PipelineStepTypeSubPipeline,
						SubPipelineID:   "wf-child",
						MaxNestingDepth: 3,
					}}, nil
				}
				return []domain.PipelineStep{{ID: "step-child", JobID: "job-child", StepRef: "child-root"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-" + run.PipelineID
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				switch id {
				case "p2":
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "p2", ParentPipelineRunID: "p1"}, nil
				case "p1":
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "p1", ParentPipelineRunID: ""}, nil
				default:
					return nil, nil
				}
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-1"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.TriggerSubPipeline(context.Background(), "wf-parent", "proj-1", nil, domain.TriggerPipeline, "p2", "")
		require.NoError(
			t, err)
	})

	t.Run("circular reference detected", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
				if pipelineID == "wf-parent" {
					return []domain.PipelineStep{{
						ID:            "step-sub",
						StepRef:       "sub",
						StepType:      domain.PipelineStepTypeSubPipeline,
						SubPipelineID: "wf-child",
					}}, nil
				}
				return []domain.PipelineStep{{ID: "step-child", JobID: "job-child", StepRef: "child-root"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-" + run.PipelineID
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				switch id {
				case "B":
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "B", ParentPipelineRunID: "A"}, nil
				case "A":
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "A", ParentPipelineRunID: "B"}, nil
				default:
					return nil, nil
				}
			},
		}

		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerSubPipeline(context.Background(), "wf-parent", "proj-1", nil, domain.TriggerPipeline, "B", "")
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "circular")
	})

	t.Run("parent not found returns depth so far", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
				if pipelineID == "wf-parent" {
					return []domain.PipelineStep{{
						ID:            "step-sub",
						StepRef:       "sub",
						StepType:      domain.PipelineStepTypeSubPipeline,
						SubPipelineID: "wf-child",
					}}, nil
				}
				return []domain.PipelineStep{{ID: "step-child", JobID: "job-child", StepRef: "child-root"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-" + run.PipelineID
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
				return nil
			},
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, nil
			},
		}
		mq := &mockEngineQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "jr-1"
			return nil
		}}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		_, err := engine.TriggerSubPipeline(context.Background(), "wf-parent", "proj-1", nil, domain.TriggerPipeline, "missing-parent", "")
		require.NoError(
			t, err)
	})
}

func TestGetNestingDepth_Direct(t *testing.T) {
	t.Parallel()
	t.Run("no parent", func(t *testing.T) {
		t.Parallel()
		engine := NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default())
		depth, err := engine.getNestingDepth(context.Background(), &domain.PipelineRun{ProjectID: "proj-1", ID: "run-a"})
		require.NoError(
			t, err)
		require.Equal(t, 0, depth)
	})

	t.Run("single parent", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				if id == "parent" {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "parent"}, nil
				}
				return nil, nil
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		depth, err := engine.getNestingDepth(context.Background(), &domain.PipelineRun{ProjectID: "proj-1", ID: "child", ParentPipelineRunID: "parent"})
		require.NoError(
			t, err)
		require.Equal(t, 1, depth)
	})

	t.Run("three levels deep", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				switch id {
				case "parent":
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "parent", ParentPipelineRunID: "grandparent"}, nil
				case "grandparent":
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "grandparent"}, nil
				default:
					return nil, nil
				}
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		depth, err := engine.getNestingDepth(context.Background(), &domain.PipelineRun{ProjectID: "proj-1", ID: "child", ParentPipelineRunID: "parent"})
		require.NoError(
			t, err)
		require.Equal(t, 2, depth)
	})

	t.Run("circular reference", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				switch id {
				case "run-b":
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "run-b", ParentPipelineRunID: "run-a"}, nil
				case "run-a":
					return &domain.PipelineRun{ProjectID: "proj-1", ID: "run-a", ParentPipelineRunID: "run-b"}, nil
				default:
					return nil, nil
				}
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.getNestingDepth(context.Background(), &domain.PipelineRun{ProjectID: "proj-1", ID: "run-a", ParentPipelineRunID: "run-b"})
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "circular parent reference",
		)
	})

	t.Run("parent not found", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, nil
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		depth, err := engine.getNestingDepth(context.Background(), &domain.PipelineRun{ProjectID: "proj-1", ID: "child", ParentPipelineRunID: "missing"})
		require.NoError(
			t, err)
		require.Equal(t, 1, depth)
	})

	t.Run("store error", func(t *testing.T) {
		t.Parallel()
		ms := &mockEngineStore{
			getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, errors.New("db error")
			},
		}
		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.getNestingDepth(context.Background(), &domain.PipelineRun{ProjectID: "proj-1", ID: "child", ParentPipelineRunID: "parent"})
		require.Error(t,
			err)
	})
}

// propagateToParent tests, exercised indirectly through OnJobRunTerminal.

func TestPropagateToParent_ChildCompleted_PIPE145(t *testing.T) {
	t.Parallel()
	// Flow: job run completed → step completed → fanIn (no children) →
	// checkPipelineCompletion (all terminal) → mark child completed →
	// propagateToParent → find parent step → mark parent step completed →
	// fanIn on parent (no deps) → checkPipelineCompletion on parent.

	counted := false

	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, jobRunID string) (*domain.PipelineStepRun, error) {
			if jobRunID != "jr-child-1" {
				return nil, nil
			}
			return &domain.PipelineStepRun{
				ID:            "sr-child-root",
				PipelineRunID: "child-run-1",
				StepRef:       "child-root",
				Status:        domain.StepRunning,
				JobRunID:      "jr-child-1",
			}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			require.False(t,
				id == "sr-child-root" &&
					status !=
						domain.
							StepCompleted,
			)

			return nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			switch id {
			case "child-run-1":
				return &domain.PipelineRun{
					ProjectID:           "proj-1",
					ID:                  "child-run-1",
					PipelineID:          "wf-child",
					PipelineVersion:     1,
					Status:              domain.WfStatusRunning,
					ParentPipelineRunID: "parent-run-1",
				}, nil
			case "parent-run-1":
				return &domain.PipelineRun{
					ProjectID:       "proj-1",
					ID:              "parent-run-1",
					PipelineID:      "wf-parent",
					PipelineVersion: 1,
					Status:          domain.WfStatusRunning,
				}, nil
			default:
				return nil, nil
			}
		},
		listStepRunsByPipelineRun: func(_ context.Context, pipelineRunID string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			switch pipelineRunID {
			case "child-run-1":
				return []domain.PipelineStepRun{
					{ID: "sr-child-root", PipelineRunID: "child-run-1", StepRef: "child-root", Status: domain.StepCompleted, Output: json.RawMessage(`{"result":"ok"}`)},
				}, nil
			case "parent-run-1":
				return []domain.PipelineStepRun{
					{ID: "sr-parent-sub", PipelineRunID: "parent-run-1", StepRef: "sub-step", Status: domain.StepCompleted},
				}, nil
			default:
				return nil, nil
			}
		},
		listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
			switch pipelineID {
			case "wf-child":
				return []domain.PipelineStep{
					{ID: "step-child-root", StepRef: "child-root", JobID: "job-c1"},
				}, nil
			case "wf-parent":
				return []domain.PipelineStep{
					{ID: "step-parent-sub", StepRef: "sub-step", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: "wf-child"},
				}, nil
			default:
				return nil, nil
			}
		},
		getStepRunByRunAndRefFn: func(_ context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
			if pipelineRunID == "parent-run-1" && stepRef == "sub-step" {
				return &domain.PipelineStepRun{
					ID:            "sr-parent-sub",
					PipelineRunID: "parent-run-1",
					StepRef:       "sub-step",
					Status:        domain.StepRunning,
				}, nil
			}
			return nil, nil
		},
		incrementStepDepsFn: func(_ context.Context, pipelineRunID, stepRef string) ([]depResult, error) {
			if pipelineRunID == "child-run-1" && stepRef == "child-root" {
				counted = true
			}
			return nil, nil // no deps to fan-in
		},
	}

	engine := NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default())
	cb := NewStepCallback(ms, engine, slog.Default())

	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{
		ID:                "jr-child-1",
		Status:            domain.RunStateCompleted,
		Result:            json.RawMessage(`{"result":"ok"}`),
		PipelineStepRunID: "sr-child-root",
	})
	require.NoError(
		t, err)
	require.True(t,
		counted,
	)
}

func TestPropagateToParent_ChildFailed(t *testing.T) {
	t.Parallel()
	// Flow: job run fails → step fails → handleFailedStep (fail_pipeline) →
	// mark child pipeline failed → cancelRemainingSteps → propagateToParent →
	// mark parent step failed → handleFailedStep on parent.

	parentStepFailed := false
	childWfMarkedFailed := false
	parentWfMarkedFailed := false

	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, jobRunID string) (*domain.PipelineStepRun, error) {
			if jobRunID != "jr-child-1" {
				return nil, nil
			}
			return &domain.PipelineStepRun{
				ID:            "sr-child-root",
				PipelineRunID: "child-run-1",
				StepRef:       "child-root",
				Status:        domain.StepRunning,
				JobRunID:      "jr-child-1",
			}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			if id == "sr-parent-sub" && status == domain.StepFailed {
				parentStepFailed = true
			}
			return nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			switch id {
			case "child-run-1":
				return &domain.PipelineRun{
					ProjectID:           "proj-1",
					ID:                  "child-run-1",
					PipelineID:          "wf-child",
					PipelineVersion:     1,
					Status:              domain.WfStatusRunning,
					ParentPipelineRunID: "parent-run-1",
				}, nil
			case "parent-run-1":
				return &domain.PipelineRun{
					ProjectID:       "proj-1",
					ID:              "parent-run-1",
					PipelineID:      "wf-parent",
					PipelineVersion: 1,
					Status:          domain.WfStatusRunning,
				}, nil
			default:
				return nil, nil
			}
		},
		updatePipelineRunStatusFn: func(_ context.Context, id string, _, to domain.PipelineRunStatus, _ map[string]any) error {
			if id == "child-run-1" && to == domain.WfStatusFailed {
				childWfMarkedFailed = true
			}
			if id == "parent-run-1" && to == domain.WfStatusFailed {
				parentWfMarkedFailed = true
			}
			return nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, pipelineRunID string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			switch pipelineRunID {
			case "child-run-1":
				// All step runs already terminal (the one step is failed)
				return []domain.PipelineStepRun{
					{ID: "sr-child-root", PipelineRunID: "child-run-1", StepRef: "child-root", Status: domain.StepFailed, Error: "job failed"},
				}, nil
			case "parent-run-1":
				return []domain.PipelineStepRun{
					{ID: "sr-parent-sub", PipelineRunID: "parent-run-1", StepRef: "sub-step", Status: domain.StepFailed},
				}, nil
			default:
				return nil, nil
			}
		},
		listStepsByPipelineVerFn: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
			switch pipelineID {
			case "wf-child":
				return []domain.PipelineStep{
					{ID: "step-child-root", StepRef: "child-root", JobID: "job-c1", OnFailure: domain.FailPipeline},
				}, nil
			case "wf-parent":
				return []domain.PipelineStep{
					{ID: "step-parent-sub", StepRef: "sub-step", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: "wf-child", OnFailure: domain.FailPipeline},
				}, nil
			default:
				return nil, nil
			}
		},
		getStepRunByRunAndRefFn: func(_ context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
			if pipelineRunID == "parent-run-1" && stepRef == "sub-step" {
				return &domain.PipelineStepRun{
					ID:            "sr-parent-sub",
					PipelineRunID: "parent-run-1",
					StepRef:       "sub-step",
					Status:        domain.StepRunning,
				}, nil
			}
			return nil, nil
		},
	}

	engine := NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default())
	cb := NewStepCallback(ms, engine, slog.Default())

	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{
		ID:                "jr-child-1",
		Status:            domain.RunStateFailed,
		Error:             "job failed",
		PipelineStepRunID: "sr-child-root",
	})
	require.NoError(
		t, err)
	require.True(t,
		childWfMarkedFailed,
	)
	require.True(t,
		parentStepFailed,
	)
	require.True(t,
		parentWfMarkedFailed,
	)
}

func TestPropagateToParent_NoParent(t *testing.T) {
	t.Parallel()
	// When ParentPipelineRunID is empty, propagateToParent is a no-op.
	// The parent's GetPipelineRun should never be called.

	parentLookedUp := false
	getRunCalls := 0

	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{
				ID:            "sr-1",
				PipelineRunID: "child-run-1",
				StepRef:       "root",
				Status:        domain.StepRunning,
				JobRunID:      "jr-1",
			}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		incrementStepDepsFn: func(_ context.Context, _ string, _ string) ([]depResult, error) {
			return nil, nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			getRunCalls++
			if id == "child-run-1" {
				return &domain.PipelineRun{
					ProjectID:           "proj-1",
					ID:                  "child-run-1",
					PipelineID:          "wf-child",
					PipelineVersion:     1,
					Status:              domain.WfStatusRunning,
					ParentPipelineRunID: "", // No parent
				}, nil
			}
			// Any other call means we tried to look up a parent
			parentLookedUp = true
			return nil, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", PipelineRunID: "child-run-1", StepRef: "root", Status: domain.StepCompleted},
			}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{ID: "step-1", StepRef: "root", JobID: "job-1"},
			}, nil
		},
	}

	engine := NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default())
	cb := NewStepCallback(ms, engine, slog.Default())

	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{
		ID:                "jr-1",
		Status:            domain.RunStateCompleted,
		Result:            json.RawMessage(`{"ok":true}`),
		PipelineStepRunID: "sr-1",
	})
	require.NoError(
		t, err)
	require.False(t,
		parentLookedUp,
	)
}

func TestPropagateToParent_ParentAlreadyTerminal_PIPE146_WFL097(t *testing.T) {
	t.Parallel()
	// When the parent pipeline run is already terminal, propagation stops.
	// GetStepRunByPipelineRunAndRef should NOT be called.

	stepRunLookedUp := false

	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{
				ID:            "sr-1",
				PipelineRunID: "child-run-1",
				StepRef:       "root",
				Status:        domain.StepRunning,
				JobRunID:      "jr-1",
			}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		incrementStepDepsFn: func(_ context.Context, _ string, _ string) ([]depResult, error) {
			return nil, nil
		},
		getPipelineRunFn: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			switch id {
			case "child-run-1":
				return &domain.PipelineRun{
					ProjectID:           "proj-1",
					ID:                  "child-run-1",
					PipelineID:          "wf-child",
					PipelineVersion:     1,
					Status:              domain.WfStatusRunning,
					ParentPipelineRunID: "parent-run-1",
				}, nil
			case "parent-run-1":
				return &domain.PipelineRun{
					ProjectID:       "proj-1",
					ID:              "parent-run-1",
					PipelineID:      "wf-parent",
					PipelineVersion: 1,
					Status:          domain.WfStatusCompleted, // Already terminal
				}, nil
			default:
				return nil, nil
			}
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", PipelineRunID: "child-run-1", StepRef: "root", Status: domain.StepCompleted},
			}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{ID: "step-1", StepRef: "root", JobID: "job-1"},
			}, nil
		},
		getStepRunByRunAndRefFn: func(_ context.Context, _, _ string) (*domain.PipelineStepRun, error) {
			stepRunLookedUp = true
			return nil, nil
		},
	}

	engine := NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default())
	cb := NewStepCallback(ms, engine, slog.Default())

	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{
		ID:                "jr-1",
		Status:            domain.RunStateCompleted,
		Result:            json.RawMessage(`{"ok":true}`),
		PipelineStepRunID: "sr-1",
	})
	require.NoError(
		t, err)
	require.False(t,
		stepRunLookedUp,
	)
}

func TestApplyStepOverrides_PIPE063(t *testing.T) {
	t.Parallel()
	t.Run("no overrides returns original steps", func(t *testing.T) {
		t.Parallel()
		steps := []domain.PipelineStep{
			{ID: "step-a", JobID: "job-a", StepRef: "a"},
			{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
		}

		gotNil, err := ApplyStepOverrides(steps, nil)
		require.NoError(
			t, err)
		require.Len(t, gotNil,
			len(
				steps))
		require.False(t,
			gotNil[0].
				StepRef != "a" ||
				gotNil[1].
					StepRef !=
					"b")
		require.False(t,
			len(gotNil[1].DependsOn) !=
				1 || gotNil[1].DependsOn[0] !=
				"a")

		gotEmpty, err := ApplyStepOverrides(steps, []domain.StepOverride{})
		require.NoError(
			t, err)
		require.Len(t, gotEmpty,
			len(steps))
		require.False(t,
			gotEmpty[0].StepRef != "a" ||
				gotEmpty[1].StepRef !=
					"b",
		)
		require.False(t,
			len(gotEmpty[1].DependsOn) !=
				1 || gotEmpty[1].DependsOn[0] != "a",
		)
	})

	t.Run("disable one step", func(t *testing.T) {
		t.Parallel()
		steps := []domain.PipelineStep{
			{ID: "step-a", JobID: "job-a", StepRef: "a"},
			{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
			{ID: "step-c", JobID: "job-c", StepRef: "c", DependsOn: []string{"b"}},
		}

		got, err := ApplyStepOverrides(steps, []domain.StepOverride{{StepRef: "b", Enabled: false}})
		require.NoError(
			t, err)
		require.Len(t, got,
			2)
		require.False(t,
			got[0].StepRef !=
				"a" || got[1].StepRef !=
				"c",
		)
		require.Empty(t, got[1].DependsOn)
	})

	t.Run("unknown step_ref returns error", func(t *testing.T) {
		t.Parallel()
		steps := []domain.PipelineStep{
			{ID: "step-a", JobID: "job-a", StepRef: "a"},
		}

		_, err := ApplyStepOverrides(steps, []domain.StepOverride{{StepRef: "nonexistent", Enabled: false}})
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "unknown step_ref",
		)
	})

	t.Run("unknown enabled step_ref returns error", func(t *testing.T) {
		t.Parallel()
		steps := []domain.PipelineStep{
			{ID: "step-a", JobID: "job-a", StepRef: "a"},
		}

		_, err := ApplyStepOverrides(steps, []domain.StepOverride{{StepRef: "nonexistent", Enabled: true}})
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "unknown step_ref",
		)
	})

	t.Run("all steps disabled returns error", func(t *testing.T) {
		t.Parallel()
		steps := []domain.PipelineStep{
			{ID: "step-a", JobID: "job-a", StepRef: "a"},
			{ID: "step-b", JobID: "job-b", StepRef: "b"},
		}

		_, err := ApplyStepOverrides(steps, []domain.StepOverride{
			{StepRef: "a", Enabled: false},
			{StepRef: "b", Enabled: false},
		})
		require.Error(t,
			err)
		assert.Contains(
			t, err.Error(), "all steps disabled",
		)
	})

	t.Run("prunes depends_on for disabled step", func(t *testing.T) {
		t.Parallel()
		steps := []domain.PipelineStep{
			{ID: "step-a", JobID: "job-a", StepRef: "a"},
			{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
			{ID: "step-c", JobID: "job-c", StepRef: "c", DependsOn: []string{"a", "b"}},
		}

		got, err := ApplyStepOverrides(steps, []domain.StepOverride{{StepRef: "b", Enabled: false}})
		require.NoError(
			t, err)
		require.Len(t, got,
			2)
		require.Equal(t,
			"c", got[1].StepRef)
		require.False(t,
			len(got[1].
				DependsOn) != 1 ||
				got[1].
					DependsOn[0] != "a",
		)
	})
}

func BenchmarkApplyStepOverrides(b *testing.B) {
	steps := make([]domain.PipelineStep, 100)
	for i := range steps {
		steps[i] = domain.PipelineStep{
			ID:      fmt.Sprintf("step-%03d", i),
			JobID:   fmt.Sprintf("job-%03d", i),
			StepRef: fmt.Sprintf("step-%03d", i),
		}
		if i > 0 {
			steps[i].DependsOn = []string{steps[i-1].StepRef}
		}
	}

	b.Run("none", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			got, err := ApplyStepOverrides(steps, nil)
			if err != nil {
				b.Fatal(err)
			}
			if len(got) != len(steps) {
				b.Fatalf("len(got) = %d", len(got))
			}
		}
	})
	b.Run("all_enabled", func(b *testing.B) {
		overrides := []domain.StepOverride{{StepRef: "step-050", Enabled: true}}
		b.ReportAllocs()
		for b.Loop() {
			got, err := ApplyStepOverrides(steps, overrides)
			if err != nil {
				b.Fatal(err)
			}
			if len(got) != len(steps) {
				b.Fatalf("len(got) = %d", len(got))
			}
		}
	})
	b.Run("disable_middle", func(b *testing.B) {
		overrides := []domain.StepOverride{{StepRef: "step-050", Enabled: false}}
		b.ReportAllocs()
		for b.Loop() {
			got, err := ApplyStepOverrides(steps, overrides)
			if err != nil {
				b.Fatal(err)
			}
			if len(got) != len(steps)-1 {
				b.Fatalf("len(got) = %d", len(got))
			}
		}
	})
	b.Run("disable_many", func(b *testing.B) {
		overrides := []domain.StepOverride{
			{StepRef: "step-020", Enabled: false},
			{StepRef: "step-040", Enabled: false},
			{StepRef: "step-060", Enabled: false},
			{StepRef: "step-080", Enabled: false},
		}
		b.ReportAllocs()
		for b.Loop() {
			got, err := ApplyStepOverrides(steps, overrides)
			if err != nil {
				b.Fatal(err)
			}
			if len(got) != len(steps)-4 {
				b.Fatalf("len(got) = %d", len(got))
			}
		}
	})
}

func TestApplyStepOverrides_DoesNotMutateInputDependsOn(t *testing.T) {
	t.Parallel()

	steps := []domain.PipelineStep{
		{ID: "step-a", JobID: "job-a", StepRef: "a"},
		{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
		{ID: "step-c", JobID: "job-c", StepRef: "c", DependsOn: []string{"a", "b"}},
	}

	got, err := ApplyStepOverrides(steps, []domain.StepOverride{{StepRef: "b", Enabled: false}})
	require.NoError(
		t, err)
	require.Len(t, got,
		2)
	require.False(t,
		len(got[1].
			DependsOn) != 1 ||
			got[1].
				DependsOn[0] != "a",
	)
	require.False(t,
		len(steps[2].DependsOn) !=
			2 || steps[2].DependsOn[0] !=
			"a" || steps[2].DependsOn[1] !=
			"b")
}

func TestTriggerPipelineWithStepOverrides(t *testing.T) {
	t.Parallel()
	t.Run("overrides filter steps at trigger", func(t *testing.T) {
		t.Parallel()
		createdStepRefs := make([]string, 0)
		enqueueCount := 0

		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{ID: "step-a", JobID: "job-a", StepRef: "a"},
					{ID: "step-b", JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}},
				}, nil
			},
			createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
				run.ID = "wr-override"
				return nil
			},
			updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
			createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
				sr.ID = "sr-" + sr.StepRef
				createdStepRefs = append(createdStepRefs, sr.StepRef)
				return nil
			},
			updateStepRunStatusFn: func(_ context.Context, id string, _ domain.StepRunStatus, _ map[string]any) error {
				require.Equal(t,
					"sr-a", id,
				)

				return nil
			},
		}

		mq := &mockEngineQueue{
			enqueueFn: func(_ context.Context, run *domain.JobRun) error {
				enqueueCount++
				run.ID = "jr-a"
				require.Equal(t,
					"job-a", run.
						JobID)
				require.Equal(t,
					"sr-a", run.
						PipelineStepRunID,
				)

				return nil
			},
		}

		engine := NewPipelineEngine(ms, mq, slog.Default())
		wfRun, err := engine.TriggerPipeline(
			context.Background(),
			"wf-1",
			"proj-1",
			json.RawMessage(`{"k":"v"}`),
			"manual",
			[]domain.StepOverride{{StepRef: "b", Enabled: false}},
			nil,
		)
		require.NoError(
			t, err)
		require.False(t,
			wfRun == nil ||
				wfRun.ID !=
					"wr-override" ||
				wfRun.Status !=
					domain.
						WfStatusRunning,
		)
		require.False(t,
			len(createdStepRefs) != 1 ||
				createdStepRefs[0] != "a")
		require.Equal(t, 1, enqueueCount)
	})

	t.Run("unknown override step_ref returns error", func(t *testing.T) {
		t.Parallel()
		createPipelineRunCalled := false

		ms := &mockEngineStore{
			getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "step-a", JobID: "job-a", StepRef: "a"}}, nil
			},
			createPipelineRunFn: func(_ context.Context, _ *domain.PipelineRun) error {
				createPipelineRunCalled = true
				return nil
			},
		}

		engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
		_, err := engine.TriggerPipeline(
			context.Background(),
			"wf-1",
			"proj-1",
			nil,
			"manual",
			[]domain.StepOverride{{StepRef: "nonexistent", Enabled: false}},
			nil,
		)
		require.Error(t,
			err)
		require.Contains(t,
			err.Error(), "unknown step_ref")
		require.False(t,
			createPipelineRunCalled,
		)
	})
}

func TestStartStep_WaitForEvent_CreatesEventTrigger(t *testing.T) {
	t.Parallel()

	var capturedTrigger *domain.EventTrigger
	var capturedStepStatus domain.StepRunStatus

	ms := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, status domain.StepRunStatus, _ map[string]any) error {
			capturedStepStatus = status
			return nil
		},
		createEventTriggerFn: func(_ context.Context, trigger *domain.EventTrigger) error {
			capturedTrigger = trigger
			return nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	stepRun := &domain.PipelineStepRun{
		ID:            "sr-1",
		PipelineRunID: "wr-1",
		StepRef:       "wait_aml",
		Status:        domain.StepPending,
	}
	step := &domain.PipelineStep{
		StepRef:          "wait_aml",
		StepType:         domain.PipelineStepTypeWaitForEvent,
		EventKey:         "aml-check:app-123",
		EventTimeoutSecs: 7200,
	}
	wfRun := &domain.PipelineRun{
		ID:        "wr-1",
		ProjectID: "proj-1",
		Payload:   json.RawMessage(`{}`),
	}
	require.NoError(
		t, engine.startStep(context.
			Background(), stepRun,
			step,
			wfRun, nil,
		))
	require.Equal(t,
		domain.StepWaiting,
		capturedStepStatus,
	)
	require.Equal(t,
		domain.StepWaiting,
		stepRun.
			Status)
	require.NotNil(t,
		stepRun.StartedAt,
	)
	require.NotNil(t,
		capturedTrigger,
	)
	require.Equal(t,
		"aml-check:app-123",
		capturedTrigger.
			EventKey,
	)
	require.Equal(t,
		"pipeline_step",
		capturedTrigger.
			SourceType,
	)
	require.Equal(t,
		"wr-1", capturedTrigger.
			PipelineRunID,
	)
	require.Equal(t,
		"sr-1", capturedTrigger.
			PipelineStepRunID,
	)
	require.Equal(t,
		domain.EventTriggerStatusWaiting,

		capturedTrigger.
			Status,
	)
	require.Equal(t, 7200, capturedTrigger.
		TimeoutSecs,
	)
	require.Equal(t,
		"proj-1",
		capturedTrigger.ProjectID,
	)
}

func TestStartStep_WaitForEvent_RendersTemplateKey(t *testing.T) {
	t.Parallel()

	var capturedTrigger *domain.EventTrigger

	ms := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		createEventTriggerFn: func(_ context.Context, trigger *domain.EventTrigger) error {
			capturedTrigger = trigger
			return nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	step := &domain.PipelineStep{
		StepRef:          "wait_aml",
		StepType:         domain.PipelineStepTypeWaitForEvent,
		EventKey:         "aml:{{app_id}}",
		EventTimeoutSecs: 3600,
	}
	wfRun := &domain.PipelineRun{
		ID:        "wr-1",
		ProjectID: "proj-1",
		Payload:   json.RawMessage(`{"app_id":"app-456"}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "wait_aml"}
	require.NoError(
		t, engine.startStep(context.
			Background(), stepRun,
			step,
			wfRun, nil,
		))
	require.NotNil(t,
		capturedTrigger,
	)
	require.Equal(t,
		"aml:app-456",
		capturedTrigger.
			EventKey,
	)
}

func TestStartStep_WaitForEvent_DefaultTimeout(t *testing.T) {
	t.Parallel()

	var capturedTrigger *domain.EventTrigger

	ms := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		createEventTriggerFn: func(_ context.Context, trigger *domain.EventTrigger) error {
			capturedTrigger = trigger
			return nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	step := &domain.PipelineStep{
		StepRef:          "wait_step",
		StepType:         domain.PipelineStepTypeWaitForEvent,
		EventKey:         "some-key",
		EventTimeoutSecs: 0, // should use default
	}
	wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}
	stepRun := &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "wait_step"}
	require.NoError(
		t, engine.startStep(context.
			Background(), stepRun,
			step,
			wfRun, nil,
		))
	require.Equal(t,
		domain.DefaultEventTimeoutSecs,

		capturedTrigger.
			TimeoutSecs,
	)
}

func TestStartStep_WaitForEvent_StoreError_PIPE106(t *testing.T) {
	t.Parallel()

	ms := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		createEventTriggerFn: func(_ context.Context, _ *domain.EventTrigger) error {
			return errors.New("db connection failed")
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	step := &domain.PipelineStep{
		StepRef:  "wait_step",
		StepType: domain.PipelineStepTypeWaitForEvent,
		EventKey: "some-key",
	}
	wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}
	stepRun := &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "wait_step"}

	err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)
	require.Error(t,
		err)
	require.Contains(t,
		err.Error(), "create event trigger")
}

func TestStartStep_WaitForEvent_EmptyEventKey(t *testing.T) {
	t.Parallel()

	var stepStatusUpdated bool
	ms := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			stepStatusUpdated = true
			return nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	step := &domain.PipelineStep{
		StepRef:  "wait_step",
		StepType: domain.PipelineStepTypeWaitForEvent,
		EventKey: "", // empty
	}
	wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}
	stepRun := &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "wait_step"}

	err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)
	require.Error(t,
		err)
	require.Contains(t,
		err.Error(), "event_key is empty")
	require.False(t,
		stepStatusUpdated,
	)

	// Step status should NOT have been updated: fail fast before DB writes.
}

func TestTriggerPipeline_WaitForEventStep_RootStep(t *testing.T) {
	t.Parallel()

	var capturedTrigger *domain.EventTrigger
	stepRunsCreated := make(map[string]*domain.PipelineStepRun)

	ms := &mockEngineStore{
		getPipelineFn: func(_ context.Context, _ string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: "wf-1", ProjectID: "proj-1", Enabled: true, Version: 1}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{
					ID:               "step-1",
					StepRef:          "wait_aml",
					StepType:         domain.PipelineStepTypeWaitForEvent,
					EventKey:         "aml-check:{{id}}",
					EventTimeoutSecs: 86400,
				},
			}, nil
		},
		createPipelineRunFn: func(_ context.Context, run *domain.PipelineRun) error {
			run.ID = "wr-1"
			return nil
		},
		createPipelineStepRunFn: func(_ context.Context, sr *domain.PipelineStepRun) error {
			sr.ID = "sr-" + sr.StepRef
			stepRunsCreated[sr.StepRef] = sr
			return nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		createEventTriggerFn: func(_ context.Context, trigger *domain.EventTrigger) error {
			capturedTrigger = trigger
			return nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	wfRun, err := engine.TriggerPipeline(
		context.Background(),
		"wf-1", "proj-1",
		json.RawMessage(`{"id":"app-789"}`),
		"manual",
		nil,
		nil,
	)
	require.NoError(
		t, err)
	require.NotNil(t,
		wfRun)
	require.NotNil(t,
		capturedTrigger,
	)
	require.Equal(t,
		"aml-check:app-789",
		capturedTrigger.
			EventKey,
	)
	require.Equal(t, 86400, capturedTrigger.
		TimeoutSecs,
	)
}

func TestStartStep_Approval_CreatesParallelEventTrigger(t *testing.T) {
	t.Parallel()

	var capturedApproval *domain.PipelineStepApproval
	var capturedTrigger *domain.EventTrigger

	ms := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		createPipelineStepApprovalFn: func(_ context.Context, approval *domain.PipelineStepApproval) error {
			capturedApproval = approval
			return nil
		},
		createEventTriggerFn: func(_ context.Context, trigger *domain.EventTrigger) error {
			capturedTrigger = trigger
			return nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	stepRun := &domain.PipelineStepRun{
		ID:            "sr-1",
		PipelineRunID: "wr-1",
		StepRef:       "approval_step",
		Status:        domain.StepPending,
	}
	step := &domain.PipelineStep{
		StepRef:             "approval_step",
		StepType:            domain.PipelineStepTypeApproval,
		ApprovalApprovers:   []string{"admin@example.com"},
		ApprovalTimeoutSecs: 86400,
	}
	wfRun := &domain.PipelineRun{
		ID:        "wr-1",
		ProjectID: "proj-1",
		Payload:   json.RawMessage(`{}`),
	}
	require.NoError(
		t, engine.startStep(context.
			Background(), stepRun,
			step,
			wfRun, nil,
		))
	require.NotNil(t,
		capturedApproval,
	)
	require.NotNil(t,
		capturedTrigger,
	)
	require.Equal(t,
		"approval:wr-1:approval_step",

		capturedTrigger.
			EventKey)
	require.Equal(t,
		"pipeline_step",
		capturedTrigger.
			SourceType,
	)
	require.Equal(t, 86400, capturedTrigger.
		TimeoutSecs,
	)
}

func TestStartStep_Approval_EventTriggerFailureNonFatal(t *testing.T) {
	t.Parallel()

	var approvalCreated bool

	ms := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		createPipelineStepApprovalFn: func(_ context.Context, _ *domain.PipelineStepApproval) error {
			approvalCreated = true
			return nil
		},
		createEventTriggerFn: func(_ context.Context, _ *domain.EventTrigger) error {
			return errors.New("unique constraint violation")
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

	stepRun := &domain.PipelineStepRun{
		ID:            "sr-1",
		PipelineRunID: "wr-1",
		StepRef:       "approval_step",
		Status:        domain.StepPending,
	}
	step := &domain.PipelineStep{
		StepRef:           "approval_step",
		StepType:          domain.PipelineStepTypeApproval,
		ApprovalApprovers: []string{"admin@example.com"},
	}
	wfRun := &domain.PipelineRun{
		ID:        "wr-1",
		ProjectID: "proj-1",
		Payload:   json.RawMessage(`{}`),
	}
	require.NoError(
		t, engine.startStep(context.
			Background(), stepRun,
			step,
			wfRun, nil,
		))
	require.True(t,
		approvalCreated,
	)
	require.Equal(t,
		domain.StepWaiting,
		stepRun.
			Status)

	// Should not error even though event trigger creation fails.
}

func TestApproveStep_SyncsEventTrigger(t *testing.T) {
	t.Parallel()

	var triggerSynced bool

	ms := &mockCallbackStore{
		getStepRunByRunAndRefFn: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{
				ID:            "sr-1",
				PipelineRunID: "wr-1",
				StepRef:       "approval_step",
				Status:        domain.StepWaiting,
			}, nil
		},
		getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
			return &domain.PipelineStepApproval{
				ID:            "approval:sr-1",
				PipelineRunID: "wr-1",
				Approvers:     []string{"admin@example.com"},
				Status:        domain.ApprovalStatusPending,
			}, nil
		},
		updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
			return nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		getEventTriggerByStepRunIDFn: func(_ context.Context, stepRunID string) (*domain.EventTrigger, error) {
			if stepRunID == "sr-1" {
				return &domain.EventTrigger{
					ID:     "evt:approval:sr-1",
					Status: domain.EventTriggerStatusWaiting,
				}, nil
			}
			return nil, nil
		},
		updateEventTriggerStatusFn: func(_ context.Context, id string, status string, _ json.RawMessage, _ *time.Time, _ string) error {
			if id == "evt:approval:sr-1" && status == domain.EventTriggerStatusReceived {
				triggerSynced = true
			}
			return nil
		},
		incrementStepDepsFn: func(_ context.Context, _ string, _ string) ([]depResult, error) {
			return nil, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{
				ProjectID:       "proj-1",
				ID:              "wr-1",
				Status:          domain.WfStatusRunning,
				PipelineID:      "wf-1",
				PipelineVersion: 1,
			}, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", StepRef: "approval_step", Status: domain.StepCompleted},
			}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "approval_step", StepType: domain.PipelineStepTypeApproval},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
	}

	cb := NewStepCallback(ms, nil, slog.Default())
	require.NoError(
		t, cb.ApproveStep(context.Background(),
			"wr-1",
			"approval_step",
			"admin@example.com",
		))
	require.True(t,
		triggerSynced,
	)
}

func TestApproveStep_EventTriggerLookupMissStillSucceeds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		lookupErr error
	}{
		{name: "no event trigger"},
		{name: "lookup error", lookupErr: errors.New("event trigger lookup failed")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			triggerUpdated := false
			ms := &mockCallbackStore{
				getStepRunByRunAndRefFn: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
					return &domain.PipelineStepRun{
						ID:            "sr-1",
						PipelineRunID: "wr-1",
						StepRef:       "approval_step",
						Status:        domain.StepWaiting,
					}, nil
				},
				getPipelineStepApprovalFn: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
					return &domain.PipelineStepApproval{
						ID:            "approval:sr-1",
						PipelineRunID: "wr-1",
						Approvers:     []string{"admin@example.com"},
						Status:        domain.ApprovalStatusPending,
					}, nil
				},
				updatePipelineStepApprovalFn: func(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
					return nil
				},
				updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
					return nil
				},
				getEventTriggerByStepRunIDFn: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
					return nil, tc.lookupErr
				},
				updateEventTriggerStatusFn: func(_ context.Context, _ string, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
					triggerUpdated = true
					return nil
				},
				incrementStepDepsFn: func(_ context.Context, _ string, _ string) ([]depResult, error) {
					return nil, nil
				},
				getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
					return &domain.PipelineRun{
						ProjectID:       "proj-1",
						ID:              "wr-1",
						Status:          domain.WfStatusRunning,
						PipelineID:      "wf-1",
						PipelineVersion: 1,
					}, nil
				},
				listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
					return []domain.PipelineStepRun{
						{ID: "sr-1", StepRef: "approval_step", Status: domain.StepCompleted},
					}, nil
				},
				listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
					return []domain.PipelineStep{
						{StepRef: "approval_step", StepType: domain.PipelineStepTypeApproval},
					}, nil
				},
				updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
					return nil
				},
			}

			cb := NewStepCallback(ms, nil, slog.Default())
			err := cb.ApproveStep(context.Background(), "wr-1", "approval_step", "admin@example.com")
			require.NoError(t, err)
			require.False(t, triggerUpdated)
		})
	}
}

func TestStartStep_Sleep_CreatesTrigger(t *testing.T) {
	t.Parallel()

	var captured *domain.EventTrigger

	ms := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		createEventTriggerFn: func(_ context.Context, trigger *domain.EventTrigger) error {
			captured = trigger
			return nil
		},
	}

	engine := NewPipelineEngine(ms, nil, slog.Default())

	step := &domain.PipelineStep{
		StepRef:           "sleep-step",
		StepType:          domain.PipelineStepTypeSleep,
		SleepDurationSecs: 300,
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-sleep-1", StepRef: "sleep-step"}
	wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1"}

	err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		captured)
	require.Equal(t,
		domain.TriggerTypeSleep,
		captured.
			TriggerType,
	)
	require.Equal(t, 300, captured.
		TimeoutSecs)
	require.Equal(t,
		domain.StepWaiting,
		stepRun.
			Status)
}

func TestStartStep_Sleep_RejectsDurationAboveCap_PIPE111(t *testing.T) {
	t.Parallel()

	ms := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			require.Fail(t,

				"oversized sleep step must not update step status")
			return nil
		},
		createEventTriggerFn: func(_ context.Context, _ *domain.EventTrigger) error {
			require.Fail(t,

				"oversized sleep step must not create an event trigger")
			return nil
		},
	}
	engine := NewPipelineEngine(ms, nil, slog.Default())

	step := &domain.PipelineStep{
		StepRef:           "sleep-too-long",
		StepType:          domain.PipelineStepTypeSleep,
		SleepDurationSecs: domain.MaxSleepDurationSecs + 1,
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-sleep-too-long", StepRef: "sleep-too-long"}
	wfRun := &domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1"}

	err := engine.startStep(context.Background(), stepRun, step, wfRun, nil)
	require.Error(t,
		err)
	require.Contains(t,
		err.Error(), "exceeds maximum")
}

// Scheduling semantics regression tests.

func TestEffectiveResourceClass(t *testing.T) {
	t.Parallel()
	tests := []struct {
		input string
		want  string
	}{
		{"", "small"},
		{"small", "small"},
		{"medium", "medium"},
		{"large", "large"},
	}
	for _, tt := range tests {
		got := effectiveResourceClass(tt.input)
		assert.Equal(t,
			tt.want, got,
		)
	}
}

func TestHasResourceClassCapacity(t *testing.T) {
	t.Parallel()

	t.Run("empty running map allows all classes", func(t *testing.T) {
		t.Parallel()
		running := map[string]int{}
		for _, class := range []string{"small", "medium", "large", ""} {
			assert.True(t, hasResourceClassCapacity(running,
				class,
			))
		}
	})

	t.Run("small limit 50", func(t *testing.T) {
		t.Parallel()
		running := map[string]int{"small": 49}
		assert.True(t, hasResourceClassCapacity(running,
			"small",
		))

		running["small"] = 50
		assert.False(t,
			hasResourceClassCapacity(running,
				"small",
			))
	})

	t.Run("medium limit 20", func(t *testing.T) {
		t.Parallel()
		running := map[string]int{"medium": 19}
		assert.True(t, hasResourceClassCapacity(running,
			"medium",
		))

		running["medium"] = 20
		assert.False(t,
			hasResourceClassCapacity(running,
				"medium",
			))
	})

	t.Run("large limit 5", func(t *testing.T) {
		t.Parallel()
		running := map[string]int{"large": 4}
		assert.True(t, hasResourceClassCapacity(running,
			"large",
		))

		running["large"] = 5
		assert.False(t,
			hasResourceClassCapacity(running,
				"large",
			))
	})

	t.Run("unknown class falls back to small limit", func(t *testing.T) {
		t.Parallel()
		running := map[string]int{"small": 50}
		assert.False(t,
			hasResourceClassCapacity(running,
				"unknown",
			))
	})

	t.Run("classes are independent", func(t *testing.T) {
		t.Parallel()
		running := map[string]int{"small": 50, "medium": 0, "large": 0}
		assert.False(t,
			hasResourceClassCapacity(running,
				"small",
			))
		assert.True(t, hasResourceClassCapacity(running,
			"medium",
		))
		assert.True(t, hasResourceClassCapacity(running,
			"large",
		))
	})
}

func BenchmarkHasResourceClassCapacity(b *testing.B) {
	running := map[string]int{
		"small":  12,
		"medium": 8,
		"large":  2,
	}

	b.Run("empty_class", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !hasResourceClassCapacity(running, "") {
				b.Fatal("expected capacity")
			}
		}
	})
	b.Run("known_class", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !hasResourceClassCapacity(running, "medium") {
				b.Fatal("expected capacity")
			}
		}
	})
	b.Run("unknown_class", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !hasResourceClassCapacity(running, "gpu") {
				b.Fatal("expected fallback capacity")
			}
		}
	})
}

func TestScheduleRunnableSteps_ConcurrencyKeySerialization(t *testing.T) {
	t.Parallel()

	// Two steps share the same concurrency_key. Only one should start.
	ms := &mockCallbackStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
			return nil, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return nil, nil
		},
	}

	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return nil
		},
	}
	meSt := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		createPipelineStepRunFn: func(_ context.Context, _ *domain.PipelineStepRun) error { return nil },
	}

	engine := NewPipelineEngine(meSt, mq, slog.Default())
	cb := NewStepCallback(ms, engine, slog.Default())

	wfRun := &domain.PipelineRun{
		ID:         "wr-1",
		PipelineID: "wf-1",
		ProjectID:  "proj-1",
	}

	steps := []domain.PipelineStep{
		{StepRef: "a", ConcurrencyKey: "deploy", JobID: "job-a"},
		{StepRef: "b", ConcurrencyKey: "deploy", JobID: "job-b"},
	}

	runnableStepRuns := []domain.PipelineStepRun{
		{ID: "sr-a", StepRef: "a", PipelineRunID: "wr-1", DepsRequired: 0, DepsCompleted: 0, Status: domain.StepPending},
		{ID: "sr-b", StepRef: "b", PipelineRunID: "wr-1", DepsRequired: 0, DepsCompleted: 0, Status: domain.StepPending},
	}

	statuses := map[string]domain.StepRunStatus{}

	err := cb.scheduleRunnableSteps(context.Background(), wfRun, steps, statuses, nil, runnableStepRuns)
	require.NoError(
		t, err)

	// Only one should have transitioned to running since they share a concurrency key.
	runningCount := 0
	for _, s := range statuses {
		if s == domain.StepRunning {
			runningCount++
		}
	}
	require.LessOrEqual(t, runningCount,
		1)
}

func TestScheduleRunnableSteps_MaxParallelSteps(t *testing.T) {
	t.Parallel()

	ms := &mockCallbackStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		getStepOutputsFn: func(_ context.Context, _ string, _ []string) (map[string]json.RawMessage, error) {
			return nil, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return nil, nil
		},
	}

	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return nil
		},
	}
	meSt := &mockEngineStore{
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
		createPipelineStepRunFn: func(_ context.Context, _ *domain.PipelineStepRun) error { return nil },
	}

	engine := NewPipelineEngine(meSt, mq, slog.Default())
	cb := NewStepCallback(ms, engine, slog.Default())

	wfRun := &domain.PipelineRun{
		ID:               "wr-1",
		PipelineID:       "wf-1",
		ProjectID:        "proj-1",
		MaxParallelSteps: 1,
	}

	steps := []domain.PipelineStep{
		{StepRef: "a", JobID: "job-a"},
		{StepRef: "b", JobID: "job-b"},
		{StepRef: "c", JobID: "job-c"},
	}

	runnableStepRuns := []domain.PipelineStepRun{
		{ID: "sr-a", StepRef: "a", PipelineRunID: "wr-1", DepsRequired: 0, DepsCompleted: 0, Status: domain.StepPending},
		{ID: "sr-b", StepRef: "b", PipelineRunID: "wr-1", DepsRequired: 0, DepsCompleted: 0, Status: domain.StepPending},
		{ID: "sr-c", StepRef: "c", PipelineRunID: "wr-1", DepsRequired: 0, DepsCompleted: 0, Status: domain.StepPending},
	}

	statuses := map[string]domain.StepRunStatus{}

	err := cb.scheduleRunnableSteps(context.Background(), wfRun, steps, statuses, nil, runnableStepRuns)
	require.NoError(
		t, err)

	runningCount := 0
	for _, s := range statuses {
		if s == domain.StepRunning {
			runningCount++
		}
	}
	require.LessOrEqual(t, runningCount,
		1)
}

func TestEnqueueApprovalNotification_CreatesDeliveries(t *testing.T) {
	t.Parallel()
	var deliveries []*domain.NotificationDelivery
	ms := &mockEngineStore{
		listEnabledNotificationChannelsFn: func(_ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{
				{ID: "ch-1", ProjectID: "proj-1"},
				{ID: "ch-2", ProjectID: "proj-1"},
			}, nil
		},
		createNotificationDeliveryFn: func(d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
	engine.enqueueApprovalNotification(context.Background(), &domain.PipelineRun{ProjectID: "proj-1"}, domain.NotificationEventApprovalCompleted, map[string]any{
		"approval_id": "appr-1",
	})
	require.Len(t, deliveries,

		2)

	for _, d := range deliveries {
		assert.Equal(t,
			domain.NotificationEventApprovalCompleted,

			d.
				EventType)
		assert.Equal(t,
			"proj-1", d.
				ProjectID)
	}
}

func TestEnqueueApprovalNotification_NoChannels(t *testing.T) {
	t.Parallel()
	deliveryCalled := false
	ms := &mockEngineStore{
		listEnabledNotificationChannelsFn: func(_ string) ([]domain.NotificationChannel, error) {
			return nil, nil
		},
		createNotificationDeliveryFn: func(_ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
	engine.enqueueApprovalNotification(context.Background(), &domain.PipelineRun{ProjectID: "proj-1"}, domain.NotificationEventApprovalExpired, map[string]any{})
	require.False(t,
		deliveryCalled,
	)
}

func TestEnqueueApprovalNotification_StoreError_PIPE187(t *testing.T) {
	t.Parallel()
	deliveryCalled := false
	ms := &mockEngineStore{
		listEnabledNotificationChannelsFn: func(_ string) ([]domain.NotificationChannel, error) {
			return nil, errors.New("db down")
		},
		createNotificationDeliveryFn: func(_ *domain.NotificationDelivery) error {
			deliveryCalled = true
			return nil
		},
	}

	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())
	engine.enqueueApprovalNotification(context.Background(), &domain.PipelineRun{ProjectID: "proj-1"}, domain.NotificationEventApprovalExpired, map[string]any{})
	require.False(t,
		deliveryCalled,
	)
}

// 4f. Pipeline engine trace capture.

// traceTestSetup installs an in-memory TracerProvider into the global OTel
// state and returns a cleanup function that restores the previous provider.
// Tests that mutate global OTel state must not run in parallel.
func traceTestSetup() (cleanup func()) {
	prev := otel.GetTracerProvider()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	otel.SetTracerProvider(tp)
	return func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prev)
	}
}

// traceTestStore returns a minimal mockEngineStore that satisfies TriggerPipeline.
// capturedRun receives the PipelineRun created during bootstrap.
func traceTestStore(capturedRun **domain.PipelineRun) *mockEngineStore {
	return &mockEngineStore{
		getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{
				ID:        id,
				ProjectID: "proj-1",
				Enabled:   true,
				Version:   1,
			}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{ID: "step-1", JobID: "job-1", StepRef: "s1", StepType: domain.PipelineStepTypeJob},
			}, nil
		},
		createPipelineRunBootstrapFn: func(_ context.Context, run *domain.PipelineRun, _ []domain.PipelineStepRun, _ time.Time) error {
			if capturedRun != nil {
				*capturedRun = run
			}
			return nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
	}
}

//nolint:paralleltest // It swaps the global tracer provider.
func TestTriggerPipeline_CapturesTraceContext_PIPE066(t *testing.T) {
	cleanup := traceTestSetup()
	defer cleanup()

	var capturedRun *domain.PipelineRun
	ms := traceTestStore(&capturedRun)
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	ctx := context.Background()
	ctx, span := otel.Tracer("test").Start(ctx, "test-trigger")
	inputTraceID := span.SpanContext().TraceID().String()
	defer span.End()

	_, err := engine.TriggerPipeline(ctx, "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		capturedRun,
	)

	tp, ok := capturedRun.TraceContext["traceparent"]
	require.True(t,
		ok)
	require.Contains(t,
		tp, inputTraceID)
}

//nolint:paralleltest // It swaps the global tracer provider.
func TestTriggerPipeline_CapturesTraceState(t *testing.T) {
	cleanup := traceTestSetup()
	defer cleanup()

	var capturedRun *domain.PipelineRun
	ms := traceTestStore(&capturedRun)
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	// Build a remote span context with a tracestate entry.
	traceID := otelTrace.TraceID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	spanID := otelTrace.SpanID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	ts, _ := otelTrace.ParseTraceState("vendor=opaque")
	sc := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: otelTrace.FlagsSampled,
		TraceState: ts,
		Remote:     true,
	})
	ctx := otelTrace.ContextWithRemoteSpanContext(context.Background(), sc)

	_, err := engine.TriggerPipeline(ctx, "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		capturedRun,
	)

	tsVal, ok := capturedRun.TraceContext["tracestate"]
	require.True(t,
		ok)
	require.Equal(t,
		"vendor=opaque",
		tsVal)
}

//nolint:paralleltest // It swaps the global tracer provider.
func TestTriggerPipeline_NoActiveSpan(t *testing.T) {
	// Use a no-op tracer provider so no valid spans are created.
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(noopTrace.NewTracerProvider())
	defer otel.SetTracerProvider(prev)

	var capturedRun *domain.PipelineRun
	ms := traceTestStore(&capturedRun)
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	_, err := engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		capturedRun,
	)
	require.Nil(t, capturedRun.
		TraceContext,
	)
}

//nolint:paralleltest // It swaps the global tracer provider.
func TestTriggerPipeline_TraceparentFormat(t *testing.T) {
	cleanup := traceTestSetup()
	defer cleanup()

	var capturedRun *domain.PipelineRun
	ms := traceTestStore(&capturedRun)
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	ctx := context.Background()
	ctx, span := otel.Tracer("test").Start(ctx, "format-test")
	defer span.End()

	_, err := engine.TriggerPipeline(ctx, "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		capturedRun,
	)

	tp := capturedRun.TraceContext["traceparent"]
	pattern := `^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`
	matched, _ := regexp.MatchString(pattern, tp)
	require.True(t,
		matched)
}

//nolint:paralleltest // It swaps the global tracer provider.
func TestTriggerPipeline_TraceStateTruncation(t *testing.T) {
	cleanup := traceTestSetup()
	defer cleanup()

	var capturedRun *domain.PipelineRun
	ms := traceTestStore(&capturedRun)
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	// Build a tracestate that exceeds 512 characters by combining multiple
	// members (W3C limits individual member values to 256 chars).
	// Each "kN=<value>," entry is key(2) + "=" + value(250) + "," = 253 chars.
	// Three entries: 253*3 - 1 (no trailing comma) = 758 > 512.
	parts := make([]string, 3)
	for i := range parts {
		parts[i] = fmt.Sprintf("k%d=%s", i, strings.Repeat("a", 250))
	}
	tsStr := strings.Join(parts, ",")
	ts, tsErr := otelTrace.ParseTraceState(tsStr)
	require.NoError(t, tsErr)
	require.Greater(t,
		len(ts.String()), 512)

	traceID := otelTrace.TraceID{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20}
	spanID := otelTrace.SpanID{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18}
	sc := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: otelTrace.FlagsSampled,
		TraceState: ts,
		Remote:     true,
	})
	ctx := otelTrace.ContextWithRemoteSpanContext(context.Background(), sc)

	_, err := engine.TriggerPipeline(ctx, "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		capturedRun,
	)

	if _, ok := capturedRun.TraceContext["tracestate"]; ok {
		require.Failf(t, "test failure",

			"tracestate should be omitted when length exceeds 512, got length %d", len(capturedRun.TraceContext["tracestate"]))
	}
}

//nolint:paralleltest // It swaps the global tracer provider.
func TestTriggerPipeline_TraceStateExactly512(t *testing.T) {
	cleanup := traceTestSetup()
	defer cleanup()

	var capturedRun *domain.PipelineRun
	ms := traceTestStore(&capturedRun)
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	// Build a tracestate that is exactly 512 bytes when serialised.
	// Use two members: "aa=<v1>,bb=<v2>" -- "aa=" (3) + v1(250) + "," (1) + "bb=" (3) + v2(255) = 512.
	tsStr := fmt.Sprintf("aa=%s,bb=%s", strings.Repeat("x", 250), strings.Repeat("y", 255))
	ts, tsErr := otelTrace.ParseTraceState(tsStr)
	require.NoError(t, tsErr)
	require.Len(t, ts.
		String(),
		512)

	traceID := otelTrace.TraceID{0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30}
	spanID := otelTrace.SpanID{0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28}
	sc := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: otelTrace.FlagsSampled,
		TraceState: ts,
		Remote:     true,
	})
	ctx := otelTrace.ContextWithRemoteSpanContext(context.Background(), sc)

	_, err := engine.TriggerPipeline(ctx, "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		capturedRun,
	)

	tsVal, ok := capturedRun.TraceContext["tracestate"]
	require.True(t,
		ok)
	require.Len(t, tsVal,
		512)
}

// 4g. Pipeline step trace propagation.

//nolint:paralleltest // It swaps the global tracer provider.
func TestStartStep_PropagatesTraceContext_PIPE067(t *testing.T) {
	cleanup := traceTestSetup()
	defer cleanup()

	var capturedRun *domain.PipelineRun
	var capturedJobRun *domain.JobRun
	ms := traceTestStore(&capturedRun)
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			capturedJobRun = run
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	// Inject a remote span context with both traceparent and tracestate.
	traceID := otelTrace.TraceID{0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3a, 0x3b, 0x3c, 0x3d, 0x3e, 0x3f, 0x40}
	spanID := otelTrace.SpanID{0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38}
	ts, _ := otelTrace.ParseTraceState("vendor=test123")
	sc := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: otelTrace.FlagsSampled,
		TraceState: ts,
		Remote:     true,
	})
	ctx := otelTrace.ContextWithRemoteSpanContext(context.Background(), sc)

	wfRun, err := engine.TriggerPipeline(ctx, "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		capturedJobRun,
	)
	require.NotNil(t,
		capturedJobRun.
			Metadata)

	tp, ok := capturedJobRun.Metadata["_trace_parent"]
	require.True(t,
		ok)

	wfTP := wfRun.TraceContext["traceparent"]
	require.Equal(t,
		wfTP, tp)

	tsVal, ok := capturedJobRun.Metadata["_trace_state"]
	require.True(t,
		ok)

	wfTS := wfRun.TraceContext["tracestate"]
	require.Equal(t,
		wfTS, tsVal,
	)
}

//nolint:paralleltest // It swaps the global tracer provider.
func TestStartStep_NoTraceContext(t *testing.T) {
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(noopTrace.NewTracerProvider())
	defer otel.SetTracerProvider(prev)

	var capturedJobRun *domain.JobRun
	ms := traceTestStore(nil)
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			capturedJobRun = run
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	_, err := engine.TriggerPipeline(context.Background(), "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		capturedJobRun,
	)

	if _, ok := capturedJobRun.Metadata["_trace_parent"]; ok {
		require.Fail(t,

			"_trace_parent should not be present when no trace context exists")
	}
	if _, ok := capturedJobRun.Metadata["_trace_state"]; ok {
		require.Fail(t,

			"_trace_state should not be present when no trace context exists")
	}
}

//nolint:paralleltest // It swaps the global tracer provider.
func TestStartStep_OnlyTraceparent(t *testing.T) {
	cleanup := traceTestSetup()
	defer cleanup()

	var capturedJobRun *domain.JobRun
	ms := traceTestStore(nil)
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			capturedJobRun = run
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	// Remote span context without tracestate.
	traceID := otelTrace.TraceID{0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b, 0x4c, 0x4d, 0x4e, 0x4f, 0x50}
	spanID := otelTrace.SpanID{0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48}
	sc := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: otelTrace.FlagsSampled,
		Remote:     true,
	})
	ctx := otelTrace.ContextWithRemoteSpanContext(context.Background(), sc)

	_, err := engine.TriggerPipeline(ctx, "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.NotNil(t,
		capturedJobRun,
	)

	if _, ok := capturedJobRun.Metadata["_trace_parent"]; !ok {
		require.Fail(t,

			"_trace_parent should be present")
	}
	if _, ok := capturedJobRun.Metadata["_trace_state"]; ok {
		require.Fail(t,

			"_trace_state should not be present when tracestate is empty")
	}
}

//nolint:paralleltest // It swaps the global tracer provider.
func TestStartStep_MultipleSteps_SameTraceID(t *testing.T) {
	cleanup := traceTestSetup()
	defer cleanup()

	var mu sync.Mutex
	var capturedJobRuns []*domain.JobRun
	ms := &mockEngineStore{
		getPipelineFn: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{
				ID:        id,
				ProjectID: "proj-1",
				Enabled:   true,
				Version:   1,
			}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{ID: "step-1", JobID: "job-1", StepRef: "s1", StepType: domain.PipelineStepTypeJob},
				{ID: "step-2", JobID: "job-2", StepRef: "s2", StepType: domain.PipelineStepTypeJob},
				{ID: "step-3", JobID: "job-3", StepRef: "s3", StepType: domain.PipelineStepTypeJob},
			}, nil
		},
		createPipelineRunBootstrapFn: func(_ context.Context, _ *domain.PipelineRun, _ []domain.PipelineStepRun, _ time.Time) error {
			return nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return nil
		},
	}
	mq := &mockEngineQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			mu.Lock()
			capturedJobRuns = append(capturedJobRuns, run)
			mu.Unlock()
			return nil
		},
	}

	engine := NewPipelineEngine(ms, mq, slog.Default())

	ctx := context.Background()
	ctx, span := otel.Tracer("test").Start(ctx, "multi-step")
	defer span.End()

	_, err := engine.TriggerPipeline(ctx, "wf-1", "proj-1", nil, "manual", nil, nil)
	require.NoError(
		t, err)
	require.Len(t, capturedJobRuns,

		3)

	firstTP := capturedJobRuns[0].Metadata["_trace_parent"]
	require.NotEmpty(t, firstTP)

	for _, jr := range capturedJobRuns[1:] {
		tp := jr.Metadata["_trace_parent"]
		require.Equal(t,
			firstTP, tp,
		)
	}
}
