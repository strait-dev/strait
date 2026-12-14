package api

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// eventEnvFixture is one event source with a job and a pipeline subscribed in
// each of two environments.
type eventEnvFixture struct {
	store *APIStoreMock
	// failJob makes the queue refuse this job's run.
	failJob string
	// signature, when set, is sent to a source that requires it.
	signature string

	mu        sync.Mutex
	jobs      []string
	pipelines []string
	audited   []domain.AuditEvent
}

func newEventEnvFixture(key *domain.APIKey) *eventEnvFixture {
	f := &eventEnvFixture{}
	jobEnvironments := map[string]string{"job-staging": "env-staging", "job-prod": "env-prod"}
	pipelineJobs := map[string]string{"wf-staging": "job-staging", "wf-prod": "job-prod"}
	f.store = &APIStoreMock{
		AreJobDependenciesSatisfiedFunc: dependenciesMet,
		GetAPIKeyByHashFunc:             func(context.Context, string) (*domain.APIKey, error) { return key, nil },
		GetEventSourceByNameFunc: func(_ context.Context, projectID, name string) (*domain.EventSource, error) {
			return &domain.EventSource{ID: "src-1", ProjectID: projectID, Name: name, Enabled: true}, nil
		},
		ListEventSubscriptionsBySourceFunc: func(context.Context, store.TenantScope, string) ([]domain.EventSubscription, error) {
			targets := []struct{ kind, id string }{
				{"job", "job-staging"},
				{"job", "job-prod"},
				{"pipeline", "wf-staging"},
				{"pipeline", "wf-prod"},
			}
			subs := make([]domain.EventSubscription, 0, len(targets))
			for _, target := range targets {
				subs = append(subs, domain.EventSubscription{
					ID: "sub-" + target.id, SourceID: "src-1", TargetType: target.kind, TargetID: target.id, Enabled: true,
				})
			}
			return subs, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			environmentID, ok := jobEnvironments[id]
			if !ok {
				return nil, store.ErrJobNotFound
			}
			return &domain.Job{ID: id, ProjectID: "proj-1", EnvironmentID: environmentID, Enabled: true, Version: 1}, nil
		},
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, pipelineID string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "run", JobID: pipelineJobs[pipelineID]}}, nil
		},
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(_ context.Context, eventKey, projectID string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID: "wait-prod", ProjectID: projectID, EnvironmentID: "env-prod", EventKey: eventKey,
				Status: domain.EventTriggerStatusWaiting, RequestedAt: time.Now(),
			}, nil
		}),
		UpdateEventTriggerStatusFromScopedFunc: func(context.Context, store.TenantScope, string, string, string, json.RawMessage, *time.Time, string) error {
			return nil
		},
		GetActiveCanaryDeploymentFunc: func(context.Context, store.ProjectScope, string) (*domain.CanaryDeployment, error) {
			return nil, domain.ErrCanaryNotFound
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, event *domain.AuditEvent) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.audited = append(f.audited, *event)
			return nil
		}),
	}
	return f
}

// dispatch sends one event. Every call names the same event, so a second one is
// a redelivery.
func (f *eventEnvFixture) dispatch(t *testing.T, rawKey string) *httptest.ResponseRecorder {
	t.Helper()
	queue := &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		if run.JobID == f.failJob {
			return errors.New("queue unavailable")
		}
		f.jobs = append(f.jobs, run.JobID)
		return nil
	}}
	engine := &mockPipelineEngineForIdem{triggerFn: func(_ context.Context, pipelineID, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.pipelines = append(f.pipelines, pipelineID)
		return &domain.PipelineRun{ID: "run-" + pipelineID}, nil
	}}
	srv := newTestServerWithPipelineEngine(t, f.store, queue, engine)
	srv.encryptor = &mockEncryptor{}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/dispatch",
		strings.NewReader(`{"source":"deploys","project_id":"proj-1","payload":{"type":"deploy"},"dedupe_key":"deploy-1","event_key":"approval:1"}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	if f.signature != "" {
		req.Header.Set("X-Event-Signature", f.signature)
	}
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	return w
}

// deliverAs sends the event again as the holder of key.
func (f *eventEnvFixture) deliverAs(t *testing.T, rawKey string, key *domain.APIKey) *httptest.ResponseRecorder {
	t.Helper()
	f.store.GetAPIKeyByHashFunc = func(context.Context, string) (*domain.APIKey, error) { return key, nil }
	return f.dispatch(t, rawKey)
}

// refusedTargets returns what the dispatch audit event records as refused.
func (f *eventEnvFixture) refusedTargets(t *testing.T) []map[string]string {
	t.Helper()
	var refused []map[string]string
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		for i := range f.audited {
			event := &f.audited[i]
			if event.Action != domain.AuditActionEventSourceDispatched {
				continue
			}
			var details struct {
				Refused []map[string]string `json:"refused_targets"`
			}
			if err := json.Unmarshal(event.Details, &details); err != nil {
				return false
			}
			refused = details.Refused
			return true
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "the dispatch is audited")
	return refused
}

func eventEnvKey(rawKey, environmentID string) *domain.APIKey {
	return &domain.APIKey{
		ID: "key-1", ProjectID: "proj-1", EnvironmentID: environmentID,
		KeyHash: hashAPIKey(rawKey), KeyPrefix: rawKey[:domain.APIKeyPrefixLen],
		Scopes: []string{domain.ScopeAll},
	}
}

func TestEventDispatchEnvironment(t *testing.T) {
	t.Parallel()
	const rawKey = "strait_event_environment_key_for_tests_1"

	t.Run("ACC-152 an environment key starts only the targets in its environment", func(t *testing.T) {
		t.Parallel()
		f := newEventEnvFixture(eventEnvKey(rawKey, "env-staging"))

		w := f.dispatch(t, rawKey)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"dispatched":2`)
		assert.Equal(t, []string{"job-staging"}, f.jobs)
		assert.Equal(t, []string{"wf-staging"}, f.pipelines)
		assert.ElementsMatch(t, []map[string]string{
			{"subscription_id": "sub-job-prod", "target_type": "job", "target_id": "job-prod", "reason": "environment_denied"},
			{"subscription_id": "sub-wf-prod", "target_type": "pipeline", "target_id": "wf-prod", "reason": "environment_denied"},
		}, f.refusedTargets(t))
	})

	t.Run("a project key starts every target", func(t *testing.T) {
		t.Parallel()
		f := newEventEnvFixture(eventEnvKey(rawKey, ""))

		w := f.dispatch(t, rawKey)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.ElementsMatch(t, []string{"job-staging", "job-prod"}, f.jobs)
		assert.ElementsMatch(t, []string{"wf-staging", "wf-prod"}, f.pipelines)
		assert.Empty(t, f.refusedTargets(t))
	})

	t.Run("ACC-153 a refused redelivery leaves a failed target to a key that may start it", func(t *testing.T) {
		t.Parallel()
		project := eventEnvKey(rawKey, "")
		staging := eventEnvKey(rawKey, "env-staging")
		f := newEventEnvFixture(project)
		deliverAs := func(key *domain.APIKey) int {
			f.store.GetAPIKeyByHashFunc = func(context.Context, string) (*domain.APIKey, error) { return key, nil }
			return f.dispatch(t, rawKey).Code
		}
		f.failJob = "job-prod"
		require.Equal(t, http.StatusServiceUnavailable, deliverAs(project))
		f.failJob, f.jobs = "", nil

		require.Equal(t, http.StatusOK, deliverAs(staging))
		assert.NotContains(t, f.jobs, "job-prod")

		require.Equal(t, http.StatusOK, deliverAs(project))
		assert.Contains(t, f.jobs, "job-prod")
	})

	t.Run("TRIG-065 an environment key is told nothing about targets outside its environment", func(t *testing.T) {
		t.Parallel()
		f := newEventEnvFixture(eventEnvKey(rawKey, "env-staging"))

		w := f.dispatch(t, rawKey)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "job-staging")
		assert.NotContains(t, w.Body.String(), "-prod")
	})

	t.Run("TRIG-065 a redelivery tells an environment key nothing an earlier key did elsewhere", func(t *testing.T) {
		t.Parallel()
		f := newEventEnvFixture(eventEnvKey(rawKey, ""))
		first := f.dispatch(t, rawKey)
		require.Equal(t, http.StatusOK, first.Code, first.Body.String())
		require.Contains(t, first.Body.String(), "job-prod")
		staging := eventEnvKey(rawKey, "env-staging")
		f.store.GetAPIKeyByHashFunc = func(context.Context, string) (*domain.APIKey, error) { return staging, nil }

		second := f.dispatch(t, rawKey)

		require.Equal(t, http.StatusOK, second.Code, second.Body.String())
		assert.Contains(t, second.Body.String(), "job-staging")
		assert.Contains(t, second.Body.String(), "wf-staging")
		assert.NotContains(t, second.Body.String(), "-prod")
	})

	t.Run("TRIG-084 a redelivery outside a wait's environment leaves its failed wake to a key that may send it", func(t *testing.T) {
		t.Parallel()
		f := newEventEnvFixture(eventEnvKey(rawKey, ""))
		var reached []domain.EventReach
		sendErr := errors.New("database unavailable")
		f.store.AddressEventFunc = func(_ context.Context, _ store.ProjectScope, event *domain.KeyEvent) error {
			if sendErr == nil {
				reached = append(reached, event.Reach)
			}
			return sendErr
		}
		require.Equal(t, http.StatusServiceUnavailable, f.deliverAs(t, rawKey, eventEnvKey(rawKey, "")).Code)
		sendErr = nil

		require.Equal(t, http.StatusOK, f.deliverAs(t, rawKey, eventEnvKey(rawKey, "env-staging")).Code)
		require.Equal(t, http.StatusOK, f.deliverAs(t, rawKey, eventEnvKey(rawKey, "")).Code)
		require.Equal(t, http.StatusOK, f.deliverAs(t, rawKey, eventEnvKey(rawKey, "")).Code)

		assert.Equal(t, []domain.EventReach{
			{EnvironmentID: "env-staging", Jobs: true, Pipelines: true},
			{AnyEnvironment: true, Jobs: true, Pipelines: true},
		}, reached)
	})

	t.Run("TRIG-084 a redelivery by a key that may not trigger jobs leaves a failed job to one that may", func(t *testing.T) {
		t.Parallel()
		f := newEventEnvFixture(eventEnvKey(rawKey, ""))
		f.failJob = "job-prod"
		require.Equal(t, http.StatusServiceUnavailable, f.deliverAs(t, rawKey, eventEnvKey(rawKey, "")).Code)
		f.failJob, f.jobs = "", nil
		pipelinesOnly := eventEnvKey(rawKey, "")
		pipelinesOnly.Scopes = []string{domain.ScopePipelinesTrigger}

		require.Equal(t, http.StatusOK, f.deliverAs(t, rawKey, pipelinesOnly).Code)
		require.Empty(t, f.jobs)

		require.Equal(t, http.StatusOK, f.deliverAs(t, rawKey, eventEnvKey(rawKey, "")).Code)
		assert.Equal(t, []string{"job-prod"}, f.jobs)
	})

	t.Run("TRIG-084 a refused redelivery of a signed event keeps its replay claim", func(t *testing.T) {
		t.Parallel()
		f := newEventEnvFixture(eventEnvKey(rawKey, ""))
		const secret = "environment-replay-secret"
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(`{"type":"deploy"}`))
		f.signature = "sha256=" + hex.EncodeToString(mac.Sum(nil))
		f.store.GetEventSourceByNameFunc = func(_ context.Context, projectID, name string) (*domain.EventSource, error) {
			return &domain.EventSource{
				ID: "src-1", ProjectID: projectID, Name: name, Enabled: true,
				SignatureHeader: "X-Event-Signature", SignatureAlgorithm: "hmac-sha256",
				SignatureSecretEnc: []byte("encrypted:" + secret),
			}, nil
		}
		f.store.TryAcquireIdempotencyKeyFunc = func(context.Context, store.ProjectScope, string, string, time.Duration) (string, int, http.Header, []byte, error) {
			return store.IdempotencyAcquired, 0, nil, nil, nil
		}
		released := 0
		f.store.DeleteIdempotencyKeyFunc = func(context.Context, store.ProjectScope, string) (int64, error) {
			released++
			return 1, nil
		}
		f.failJob = "job-prod"
		require.Equal(t, http.StatusServiceUnavailable, f.deliverAs(t, rawKey, eventEnvKey(rawKey, "")).Code)
		require.Equal(t, 1, released)
		f.failJob = ""

		require.Equal(t, http.StatusOK, f.deliverAs(t, rawKey, eventEnvKey(rawKey, "env-staging")).Code)

		assert.Equal(t, 1, released)
	})

	t.Run("ACC-152 a target that cannot be checked starts nothing and the sender retries", func(t *testing.T) {
		t.Parallel()
		f := newEventEnvFixture(eventEnvKey(rawKey, "env-staging"))
		f.store.ListStepsByPipelineVersionFunc = func(context.Context, string, int) ([]domain.PipelineStep, error) {
			return nil, errors.New("database unavailable")
		}

		w := f.dispatch(t, rawKey)

		assert.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
		assert.Empty(t, f.pipelines)
	})
}
