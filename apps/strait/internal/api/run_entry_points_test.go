package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

// Every way the API creates a run builds it from the job the same way. These
// tests name what each entry point gives the run.

const entryPointDefaultTTL = 2 * time.Hour

func entryPointJob() domain.Job {
	return domain.Job{
		ID: "job-1", ProjectID: "proj-1", Slug: "child", Enabled: true, Version: 3, VersionID: "version-3",
		ExecutionMode: domain.ExecutionModeWorker, Queue: "critical", TimeoutSecs: 30,
		Tags:               map[string]string{"team": "platform"},
		DefaultRunMetadata: map[string]string{"region": "eu"},
	}
}

// assertPinned checks what every run takes from its job.
func assertPinned(t *testing.T, run *domain.JobRun) {
	t.Helper()
	assert.NotEmpty(t, run.ID)
	assert.Equal(t, "job-1", run.JobID)
	assert.Equal(t, "proj-1", run.ProjectID)
	assert.Equal(t, 1, run.Attempt)
	assert.Equal(t, 3, run.JobVersion)
	assert.Equal(t, "version-3", run.JobVersionID)
	assert.Equal(t, domain.ExecutionModeWorker, run.ExecutionMode)
	assert.Equal(t, "critical", run.QueueName)
}

// assertJobDefaults checks what a run asked of a job takes on top.
func assertJobDefaults(t *testing.T, run *domain.JobRun) {
	t.Helper()
	assertPinned(t, run)
	assert.Equal(t, "platform", run.Tags["team"])
	assert.Equal(t, "eu", run.Metadata["region"])
	require.NotNil(t, run.ExpiresAt)
	assert.WithinDuration(t, time.Now().Add(entryPointDefaultTTL), *run.ExpiresAt, time.Minute)
}

type entryPointServer struct {
	*Server

	store    *APIStoreMock
	enqueued []*domain.JobRun
	stored   []*domain.JobRun
}

func newEntryPointServer(t *testing.T, ms *APIStoreMock) *entryPointServer {
	t.Helper()
	e := &entryPointServer{store: ms}
	if ms.GetJobFunc == nil {
		ms.GetJobFunc = func(context.Context, string) (*domain.Job, error) {
			job := entryPointJob()
			return &job, nil
		}
	}
	if ms.AreJobDependenciesSatisfiedFunc == nil {
		ms.AreJobDependenciesSatisfiedFunc = dependenciesMet
	}
	ms.CreateRunFunc = func(_ context.Context, run *domain.JobRun) error {
		e.stored = append(e.stored, run)
		return nil
	}
	e.Server = newTestServer(t, ms, &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		e.enqueued = append(e.enqueued, run)
		return nil
	}}, nil)
	e.config.DefaultRunTTLSecs = int(entryPointDefaultTTL / time.Second)
	return e
}

func (e *entryPointServer) serve(t *testing.T, r *http.Request) *domain.JobRun {
	t.Helper()
	w := httptest.NewRecorder()
	e.ServeHTTP(w, r)
	require.Less(t, w.Code, http.StatusMultipleChoices, w.Body.String())
	require.Len(t, e.enqueued, 1, w.Body.String())
	return e.enqueued[0]
}

func TestRUNS343_TriggerAndBulkBuildTheSameRun(t *testing.T) {
	t.Parallel()

	const fields = `"payload":{"dependency_key":"order-7"},"tags":{"tier":"gold"},"priority":4,"concurrency_key":"c-1","max_attempts":5`
	for name, tt := range map[string]struct{ path, body, route string }{
		"single": {path: "/v1/jobs/job-1/trigger", body: `{` + fields + `}`, route: triggerJobRoute},
		"bulk":   {path: "/v1/jobs/job-1/trigger/bulk", body: `{"items":[{` + fields + `}]}`, route: bulkTriggerJobRoute},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := newEntryPointServer(t, &APIStoreMock{}).serve(t, authedProjectRequest(http.MethodPost, tt.path, tt.body, "proj-1"))

			assertJobDefaults(t, run)
			assert.Equal(t, map[string]string{"team": "platform", "tier": "gold"}, run.Tags)
			assert.Equal(t, "order-7", run.Metadata[dependencyKeyMetadata])
			assert.Equal(t, tt.route, run.Metadata[domain.RunMetadataSentryRoute])
			assert.Equal(t, domain.TriggerManual, run.TriggeredBy)
			assert.Equal(t, 4, run.Priority)
			assert.Equal(t, "c-1", run.ConcurrencyKey)
			assert.Equal(t, 5, run.MaxAttemptsOverride)
		})
	}
}

func entryPointEventStore() *APIStoreMock {
	es := newTrigEventStore("job-1")
	es.setSubs(trigJobSub("sub-1", "job-1", true, ""))
	ms := es.mock()
	ms.GetJobFunc = func(context.Context, string) (*domain.Job, error) {
		job := entryPointJob()
		return &job, nil
	}
	return ms
}

func TestRUNS344_EventDispatchGivesTheRunWhatATriggerGives(t *testing.T) {
	t.Parallel()

	e := newEntryPointServer(t, entryPointEventStore())
	status, _ := eventDispatchSend(t, e.Server, "", nil)

	require.Equal(t, http.StatusOK, status)
	require.Len(t, e.enqueued, 1)
	run := e.enqueued[0]
	assertJobDefaults(t, run)
	assert.Equal(t, domain.TriggerEvent, run.TriggeredBy)
	assert.Equal(t, "event_subscription:sub-1", run.CreatedBy)
}

func TestRUNS345_EventDispatchPassesTheDependencyGate(t *testing.T) {
	t.Parallel()

	ms := entryPointEventStore()
	ms.ListJobDependenciesFunc = func(context.Context, string, int, *domain.PageCursor) ([]domain.JobDependency, error) {
		return []domain.JobDependency{{DependsOnJobID: "job-up", Condition: "completed"}}, nil
	}
	ms.AreJobDependenciesSatisfiedFunc = func(context.Context, *domain.JobRun) (bool, error) { return false, nil }
	e := newEntryPointServer(t, ms)

	w := trigDispatch(t, e.Server, `{"dependency_key":"order-7"}`, nil)

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Empty(t, e.enqueued, "a held run is not enqueued")
	require.Len(t, e.stored, 1)
	assert.Equal(t, domain.RunStateWaiting, e.stored[0].Status)
	assert.Equal(t, "order-7", e.stored[0].Metadata[dependencyKeyMetadata])
	assert.Equal(t, 1, trigDispatched(t, w))
}

func TestRUNS346_ReplayBuildsFromTheJobAndTheOriginal(t *testing.T) {
	t.Parallel()

	e := newEntryPointServer(t, &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{
				ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateCompleted, JobVersion: 3,
				Priority: 6, ConcurrencyKey: "c-1", Tags: map[string]string{"tier": "gold"},
				IdempotencyKey: "once", Payload: json.RawMessage(`{"a":1}`),
			}, nil
		},
	})

	run := e.serve(t, authedProjectRequest(http.MethodPost, "/v1/runs/run-old/replay", "", "proj-1"))

	assertJobDefaults(t, run)
	assert.Equal(t, map[string]string{"team": "platform", "tier": "gold"}, run.Tags)
	assert.Equal(t, "run-old", run.ReplayOfRunID)
	assert.Equal(t, domain.TriggerReplay, run.TriggeredBy)
	assert.Equal(t, 6, run.Priority)
	assert.Equal(t, "c-1", run.ConcurrencyKey)
	assert.Empty(t, run.IdempotencyKey)
}

func TestRUNS347_BatchFlushBuildsFromTheJob(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetJobFunc: func(context.Context, string) (*domain.Job, error) {
			job := entryPointJob()
			job.BatchWindowSecs, job.BatchMaxSize, job.RunTTLSecs = 60, 1, 600
			return &job, nil
		},
		InsertBatchBufferItemFunc: func(context.Context, *domain.BatchBufferItem) error { return nil },
		CountBatchBufferItemsFunc: func(context.Context, string, string) (int, error) { return 1, nil },
		DrainBatchBufferFunc: func(context.Context, string, string, int) ([]domain.BatchBufferItem, error) {
			return []domain.BatchBufferItem{{Payload: json.RawMessage(`{"n":1}`)}}, nil
		},
	}

	run := newEntryPointServer(t, ms).serve(t, authedProjectRequest(http.MethodPost, "/v1/jobs/job-1/trigger", `{"priority":3}`, "proj-1"))

	assertPinned(t, run)
	assert.Equal(t, "platform", run.Tags["team"])
	assert.Equal(t, "eu", run.Metadata["region"])
	require.NotNil(t, run.ExpiresAt)
	assert.WithinDuration(t, time.Now().Add(10*time.Minute), *run.ExpiresAt, time.Minute, "the job's run TTL")
	assert.Equal(t, "batch", run.TriggeredBy)
	assert.Equal(t, 3, run.Priority)
	assert.JSONEq(t, `{"items":[{"n":1}]}`, string(run.Payload))
}

// A run that a run starts carries only what its parent gives it: no job tags,
// no default metadata and no start deadline.
func TestRUNS348_SpawnAndContinueCarryOnlyWhatTheParentGives(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct{ path, body, trigger string }{
		"spawn":    {path: "/sdk/v1/runs/run-parent/spawn", body: `{"job_slug":"child","project_id":"proj-1"}`, trigger: domain.TriggerSpawn},
		"continue": {path: "/sdk/v1/runs/run-parent/continue", body: `{}`, trigger: domain.TriggerManual},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEntryPointServer(t, &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning}, nil
				},
				GetJobBySlugFunc: func(context.Context, store.TenantScope, string) (*domain.Job, error) {
					job := entryPointJob()
					return &job, nil
				},
			})

			run := e.serve(t, sdkRequest(t, http.MethodPost, tt.path, "run-parent", tt.body))

			assertPinned(t, run)
			assert.Equal(t, tt.trigger, run.TriggeredBy)
			assert.Empty(t, run.Tags)
			assert.Empty(t, run.Metadata)
			assert.Nil(t, run.ExpiresAt)
		})
	}
}

// A compensation run must not expire in the queue: nothing would undo the step.
func TestRUNS349_CompensationRunsHaveNoStartDeadline(t *testing.T) {
	t.Parallel()

	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1", Tags: map[string]string{"env": "prod"}}
	_, jobRuns, err := buildManualCompensationRuns(wfRun, &pipelines.CompensationPlan{
		Steps: []pipelines.CompensationStep{{StepRunID: "wsr-1", StepRef: "charge", CompensationJobID: "job-refund", TimeoutSecs: 45}},
	})

	require.NoError(t, err)
	require.Len(t, jobRuns, 1)
	run := jobRuns[0]
	assert.Equal(t, "job-refund", run.JobID)
	assert.Equal(t, "proj-1", run.ProjectID)
	assert.Equal(t, domain.TriggerPipeline, run.TriggeredBy)
	assert.Equal(t, 45, run.TimeoutSecsOverride)
	assert.Equal(t, map[string]string{"env": "prod"}, run.Tags)
	assert.Equal(t, "wfr-1", run.Metadata[domain.RunMetadataCompensationPipelineRunID])
	assert.Nil(t, run.ExpiresAt)
	assert.Zero(t, run.JobVersion, "the insert pins the current version")
}
