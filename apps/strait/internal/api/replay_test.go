package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type replayFixture struct {
	srv      *Server
	store    *APIStoreMock
	enqueued []*domain.JobRun
}

// newReplayFixture serves one original run of a job that is now at version 2.
//
//nolint:gocritic // The fixture keeps its own copy of the original run.
func newReplayFixture(t *testing.T, original domain.JobRun) *replayFixture {
	t.Helper()
	fixture := &replayFixture{}
	fixture.store = &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			run := original
			run.ID = id
			return &run, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID: id, ProjectID: "proj-1", Enabled: true, Version: 2, VersionID: "version-2",
				ExecutionMode: domain.ExecutionModeHTTP, Queue: "new", TimeoutSecs: 30,
			}, nil
		},
	}
	fixture.srv = newTestServer(t, versionedStore{APIStoreMock: fixture.store}, &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			fixture.enqueued = append(fixture.enqueued, run)
			return nil
		},
	}, nil)
	return fixture
}

func (f *replayFixture) post(path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	f.srv.ServeHTTP(w, authedRequest(http.MethodPost, path, body))
	return w
}

func deadLetterOriginal() domain.JobRun {
	return domain.JobRun{
		JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateDeadLetter, Attempt: 3,
		JobVersion: 1, JobVersionID: "version-1", Payload: json.RawMessage(`{"a":1}`),
	}
}

// A replay is a new run linked to its original, which is never written again.
func TestReplayCreatesALinkedRun(t *testing.T) {
	t.Parallel()

	for name, path := range map[string]string{
		"RUNS-174 replay":             "/v1/runs/run-dead/replay",
		"RUNS-174 dead letter replay": "/v1/runs/run-dead/dlq-replay",
		"RUNS-174 admin replay":       "/v1/admin/dlq/run-dead/replay",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture := newReplayFixture(t, deadLetterOriginal())

			w := fixture.post(path, "")

			require.Less(t, w.Code, http.StatusMultipleChoices, w.Body.String())
			require.Len(t, fixture.enqueued, 1)
			replay := fixture.enqueued[0]
			assert.NotEqual(t, "run-dead", replay.ID)
			assert.Equal(t, "run-dead", replay.ReplayOfRunID)
			assert.Equal(t, domain.TriggerReplay, replay.TriggeredBy)
			assert.Equal(t, 1, replay.Attempt, "R7 a replay starts at attempt 1")
			assert.Equal(t, 1, replay.JobVersion, "the same version as the original")
			assert.Equal(t, "version-1", replay.JobVersionID)
			assert.Equal(t, domain.ExecutionModeWorker, replay.ExecutionMode, "the mode of that version")
			assert.Equal(t, "old", replay.QueueName)
			assert.JSONEq(t, `{"a":1}`, string(replay.Payload))
			assert.Empty(t, fixture.store.UpdateRunStatusScopedCalls(), "RUNS-144 the original never moves")

			var body domain.JobRun
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
			assert.Equal(t, replay.ID, body.ID)
		})
	}
}

func TestBulkReplayAuditsTheProjectWithoutAProjectHeader(t *testing.T) {
	t.Parallel()

	for name, path := range map[string]string{
		"RUNS-221 bulk dead-letter replay": "/v1/runs/bulk-dlq-replay",
		"RUNS-221 bulk replay":             "/v1/runs/bulk-replay",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			audits := &auditCapture{}
			fixture := newReplayFixture(t, deadLetterOriginal())
			fixture.store.AppendAuditEventsFunc = perAuditEvent(audits.record)

			w := fixture.post(path, `{"run_ids":["run-dead"]}`)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			action := domain.AuditActionRunBulkReplayed
			if path == "/v1/runs/bulk-dlq-replay" {
				action = domain.AuditActionRunBulkReplayedDeadletter
			}
			events := audits.findByAction(action)
			require.Len(t, events, 1)
			assert.Equal(t, "proj-1", events[0].ProjectID)
		})
	}
}

func TestReplayOnAChosenVersion(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-175 a newer version", func(t *testing.T) {
		t.Parallel()
		fixture := newReplayFixture(t, deadLetterOriginal())

		w := fixture.post("/v1/runs/run-dead/replay?version=2", "")

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.Len(t, fixture.enqueued, 1)
		assert.Equal(t, 2, fixture.enqueued[0].JobVersion)
		assert.Equal(t, "version-2", fixture.enqueued[0].JobVersionID)
		assert.Equal(t, "new", fixture.enqueued[0].QueueName)
	})

	older := deadLetterOriginal()
	older.JobVersion = 2
	for _, tc := range []struct {
		name     string
		original domain.JobRun
		version  string
		want     int
	}{
		{name: "RUNS-175 a version the job does not have", original: deadLetterOriginal(), version: "7", want: http.StatusNotFound},
		{name: "RUNS-175 a version older than the original's", original: older, version: "1", want: http.StatusBadRequest},
		{name: "RUNS-175 a version that is not a number", original: deadLetterOriginal(), version: "latest", want: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture := newReplayFixture(t, tc.original)

			w := fixture.post("/v1/runs/run-dead/dlq-replay?version="+tc.version, "")

			assert.Equal(t, tc.want, w.Code, w.Body.String())
			assert.Empty(t, fixture.enqueued)
		})
	}
}

func TestReplayStates(t *testing.T) {
	t.Parallel()

	for _, state := range []domain.RunStateName{
		domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateTimedOut,
		domain.RunStateExpired, domain.RunStateCanceled, domain.RunStateDeadLetter,
	} {
		t.Run("RUNS-176 "+string(state), func(t *testing.T) {
			t.Parallel()
			original := deadLetterOriginal()
			original.Status = state
			fixture := newReplayFixture(t, original)

			w := fixture.post("/v1/runs/run-1/replay", "")

			require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
			assert.Len(t, fixture.enqueued, 1)
		})
	}

	for _, state := range []domain.RunStateName{
		domain.RunStateScheduled, domain.RunStateQueued, domain.RunStateRunning,
		domain.RunStateWaiting, domain.RunStatePaused,
	} {
		t.Run("RUNS-176 an unfinished run in "+string(state)+" is refused", func(t *testing.T) {
			t.Parallel()
			original := deadLetterOriginal()
			original.Status = state
			fixture := newReplayFixture(t, original)

			w := fixture.post("/v1/runs/run-1/replay", "")

			assert.Equal(t, http.StatusConflict, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), ErrorCodeInvalidRunState)
			assert.Empty(t, fixture.enqueued)
		})
	}
}

func TestDeadLetterReplayRefusals(t *testing.T) {
	t.Parallel()

	t.Run("a run that is not a dead letter answers 409", func(t *testing.T) {
		t.Parallel()
		original := deadLetterOriginal()
		original.Status = domain.RunStateFailed
		fixture := newReplayFixture(t, original)

		for _, path := range []string{"/v1/runs/run-1/dlq-replay", "/v1/admin/dlq/run-1/replay"} {
			assert.Equal(t, http.StatusConflict, fixture.post(path, "").Code, path)
		}
		assert.Empty(t, fixture.enqueued)
	})

	t.Run("a dead letter replayed before answers 409", func(t *testing.T) {
		t.Parallel()
		fixture := newReplayFixture(t, deadLetterOriginal())
		fixture.store.SetDeadLetterRefusal(func(string) error { return store.ErrRunAlreadyReplayed })

		for _, path := range []string{"/v1/runs/run-1/dlq-replay", "/v1/admin/dlq/run-1/replay"} {
			assert.Equal(t, http.StatusConflict, fixture.post(path, "").Code, path)
		}
		assert.Empty(t, fixture.enqueued)
		assert.Empty(t, fixture.store.AppendAuditEventsCalls())
	})
}

func TestBulkDeadLetterReplay(t *testing.T) {
	t.Parallel()

	var response struct {
		Count    int             `json:"count"`
		Replayed []domain.JobRun `json:"replayed"`
		Skipped  []string        `json:"skipped"`
	}
	fixture := newReplayFixture(t, deadLetterOriginal())
	fixture.store.SetDeadLetterRefusal(func(id string) error {
		if id == "run-2" {
			return store.ErrRunAlreadyReplayed
		}
		return nil
	})

	w := fixture.post("/v1/runs/bulk-dlq-replay", `{"run_ids":["run-1","run-2","run-3"]}`)

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	assert.Equal(t, 2, response.Count)
	assert.Equal(t, []string{"run-2"}, response.Skipped)
	require.Len(t, response.Replayed, 2)
	assert.Equal(t, "run-1", response.Replayed[0].ReplayOfRunID)
	assert.Equal(t, "run-3", response.Replayed[1].ReplayOfRunID)

	w = fixture.post("/v1/runs/bulk-dlq-replay", `{"run_ids":["run-2"]}`)
	assert.Equal(t, http.StatusConflict, w.Code, w.Body.String())
}

func TestAdminDeadLetterReplayAudit(t *testing.T) {
	t.Parallel()

	fixture := newReplayFixture(t, deadLetterOriginal())
	var audit *domain.AuditEvent
	fixture.store.AppendAuditEventsFunc = perAuditEvent(func(_ context.Context, event *domain.AuditEvent) error {
		audit = event
		return nil
	})

	w := fixture.post("/v1/admin/dlq/run-1/replay", "")

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Len(t, fixture.enqueued, 1)
	require.NotNil(t, audit)
	assert.Equal(t, "dlq.replay", audit.Action)
	assert.Equal(t, "job_run", audit.ResourceType)
	assert.Equal(t, "run-1", audit.ResourceID)
	assert.Equal(t, "proj-1", audit.ProjectID)
	assert.Contains(t, string(audit.Details), fixture.enqueued[0].ID)
}
