package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func requireValidationEnvelope(t *testing.T, rec *httptest.ResponseRecorder, wantDetails []string) {
	t.Helper()
	require.Equal(t, http.StatusUnprocessableEntity, rec.Code, rec.Body.String())
	env := decodeEnvelope(t, rec)
	require.NotNil(t, env.Error)
	assert.Equal(t, ErrorCodeValidationFailed, env.Error.Code)
	assert.Equal(t, "validation failed", env.Error.Message)
	assert.Equal(t, wantDetails, env.Error.Details)
}

func requireValidationErrorDetails(t *testing.T, err error, wantDetails []string) {
	t.Helper()
	require.Error(t, err)
	var typed *typedAPIError
	require.ErrorAs(t, err, &typed)
	assert.Equal(t, http.StatusUnprocessableEntity, typed.status)
	assert.Equal(t, ErrorCodeValidationFailed, typed.apiError.Code)
	assert.Equal(t, "validation failed", typed.apiError.Message)
	assert.Equal(t, wantDetails, typed.apiError.Details)
}

func TestCreateJobRequestDirectValidation(t *testing.T) {
	t.Parallel()

	t.Run("valid boundaries are accepted", func(t *testing.T) {
		t.Parallel()
		req := &CreateJobRequest{
			ProjectID:             "proj-1",
			Name:                  strings.Repeat("\u754c", validationMaxNameLength),
			Slug:                  strings.Repeat("s", validationMaxNameLength),
			Description:           strings.Repeat("d", validationMaxDescriptionLength),
			EndpointURL:           "HTTPS://EXAMPLE.COM/hook",
			EndpointSigningSecret: strings.Repeat("e", validationSecretMinLength),
			WebhookSecret:         strings.Repeat("w", validationSecretMaxLength),
			FallbackEndpointURL:   "https://example.com/fallback",
			MaxAttempts:           validationMaxAttempts,
			TimeoutSecs:           validationMinPositive,
			RetryStrategy:         "custom",
			RunTimeoutSecs:        validationMaxRunTimeoutSecs,
			RetryPriorityBoost:    validationMaxRetryBoost,
			VersionPolicy:         "pin",
			CronOverlapPolicy:     "cancel_running",
			ExecutionMode:         "worker",
			PoisonPillThreshold:   new(validationMinPositive),
		}
		require.NoError(t, validateCreateJobRequest(req))
	})

	t.Run("missing required fields", func(t *testing.T) {
		t.Parallel()
		err := validateCreateJobRequest(&CreateJobRequest{})
		requireValidationErrorDetails(t, err, []string{
			"project_id: failed on 'required'",
			"name: failed on 'required'",
			"slug: failed on 'required'",
		})
	})

	t.Run("invalid fields keep tag order and public names", func(t *testing.T) {
		t.Parallel()
		req := &CreateJobRequest{
			ProjectID:             "proj-1",
			Name:                  strings.Repeat("n", validationMaxNameLength+1),
			Slug:                  strings.Repeat("s", validationMaxNameLength+1),
			Description:           strings.Repeat("d", validationMaxDescriptionLength+1),
			EndpointURL:           "not a url",
			EndpointSigningSecret: strings.Repeat("e", validationSecretMinLength-1),
			WebhookSecret:         strings.Repeat("w", validationSecretMaxLength+1),
			FallbackEndpointURL:   "://bad",
			MaxAttempts:           101,
			TimeoutSecs:           -1,
			MaxConcurrency:        -1,
			MaxConcurrencyPerKey:  -1,
			RateLimitMax:          -1,
			RateLimitWindowSecs:   -1,
			DedupWindowSecs:       -1,
			RunTTLSecs:            -1,
			RetryStrategy:         "bogus",
			RunTimeoutSecs:        2_592_001,
			RetryPriorityBoost:    11,
			VersionPolicy:         "latest",
			CronOverlapPolicy:     "queue",
			DebounceWindowSecs:    -1,
			BatchWindowSecs:       -1,
			BatchMaxSize:          -1,
			ExecutionMode:         "grpc",
			PoisonPillThreshold:   new(0),
		}
		err := validateCreateJobRequest(req)
		requireValidationErrorDetails(t, err, []string{
			"name: failed on 'max'",
			"slug: failed on 'max'",
			"description: failed on 'max'",
			"endpoint_url: failed on 'url'",
			"endpoint_signing_secret: failed on 'min'",
			"webhook_secret: failed on 'max'",
			"fallback_endpoint_url: failed on 'url'",
			"max_attempts: failed on 'max'",
			"timeout_secs: failed on 'min'",
			"max_concurrency: failed on 'min'",
			"max_concurrency_per_key: failed on 'min'",
			"rate_limit_max: failed on 'min'",
			"rate_limit_window_secs: failed on 'min'",
			"dedup_window_secs: failed on 'min'",
			"run_ttl_secs: failed on 'min'",
			"retry_strategy: failed on 'oneof'",
			"run_timeout_secs: failed on 'max'",
			"retry_priority_boost: failed on 'max'",
			"version_policy: failed on 'oneof'",
			"cron_overlap_policy: failed on 'oneof'",
			"debounce_window_secs: failed on 'min'",
			"batch_window_secs: failed on 'min'",
			"batch_max_size: failed on 'min'",
			"execution_mode: failed on 'oneof'",
			"poison_pill_threshold: failed on 'min'",
		})
	})

	t.Run("max attempts lower bound", func(t *testing.T) {
		t.Parallel()
		err := validateCreateJobRequest(&CreateJobRequest{
			ProjectID:          "proj-1",
			Name:               "Job",
			Slug:               "job",
			MaxAttempts:        -1,
			RunTimeoutSecs:     -1,
			RetryPriorityBoost: -1,
		})
		requireValidationErrorDetails(t, err, []string{
			"max_attempts: failed on 'min'",
			"run_timeout_secs: failed on 'min'",
			"retry_priority_boost: failed on 'min'",
		})
	})

	t.Run("unicode length counts runes", func(t *testing.T) {
		t.Parallel()
		err := validateCreateJobRequest(&CreateJobRequest{
			ProjectID: "proj-1",
			Name:      strings.Repeat("\u754c", validationMaxNameLength+1),
			Slug:      "job",
		})
		requireValidationErrorDetails(t, err, []string{"name: failed on 'max'"})
	})
}

func TestUpdateJobRequestDirectValidation(t *testing.T) {
	t.Parallel()

	t.Run("empty request is accepted", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, validateUpdateJobRequestFields(UpdateJobRequest{}))
	})

	t.Run("valid boundaries are accepted", func(t *testing.T) {
		t.Parallel()
		req := UpdateJobRequest{
			EndpointURL:           new("https://example.com/hook"),
			EndpointSigningSecret: new(strings.Repeat("e", validationSecretMaxLength)),
			WebhookSecret:         new(strings.Repeat("w", validationSecretMinLength)),
			FallbackEndpointURL:   new("https://example.com/fallback"),
			MaxAttempts:           new(validationMaxAttempts),
			TimeoutSecs:           new(validationMinPositive),
			MaxConcurrency:        new(0),
			MaxConcurrencyPerKey:  new(0),
			RateLimitMax:          new(0),
			RateLimitWindowSecs:   new(0),
			DedupWindowSecs:       new(0),
			RunTTLSecs:            new(0),
			RetryStrategy:         new("custom"),
			RunTimeoutSecs:        new(validationMaxRunTimeoutSecs),
			RetryPriorityBoost:    new(validationMaxRetryBoost),
			VersionPolicy:         new("pin"),
			CronOverlapPolicy:     new("cancel_running"),
			DebounceWindowSecs:    new(0),
			BatchWindowSecs:       new(0),
			BatchMaxSize:          new(0),
			ExecutionMode:         new("worker"),
			PoisonPillThreshold:   new(validationMinPositive),
		}
		require.NoError(t, validateUpdateJobRequestFields(req))
	})

	t.Run("invalid pointer fields use public names", func(t *testing.T) {
		t.Parallel()
		req := UpdateJobRequest{
			EndpointURL:           new("not a url"),
			EndpointSigningSecret: new(strings.Repeat("e", validationSecretMinLength-1)),
			WebhookSecret:         new(strings.Repeat("w", validationSecretMaxLength+1)),
			FallbackEndpointURL:   new("://bad"),
			MaxAttempts:           new(0),
			TimeoutSecs:           new(0),
			MaxConcurrency:        new(-1),
			MaxConcurrencyPerKey:  new(-1),
			RateLimitMax:          new(-1),
			RateLimitWindowSecs:   new(-1),
			DedupWindowSecs:       new(-1),
			RunTTLSecs:            new(-1),
			RetryStrategy:         new("bogus"),
			RunTimeoutSecs:        new(2_592_001),
			RetryPriorityBoost:    new(11),
			VersionPolicy:         new("minor"),
			CronOverlapPolicy:     new("queue"),
			DebounceWindowSecs:    new(-1),
			BatchWindowSecs:       new(-1),
			BatchMaxSize:          new(-1),
			ExecutionMode:         new("grpc"),
			PoisonPillThreshold:   new(0),
		}
		err := validateUpdateJobRequestFields(req)
		requireValidationErrorDetails(t, err, []string{
			"endpoint_url: failed on 'url'",
			"endpoint_signing_secret: failed on 'min'",
			"webhook_secret: failed on 'max'",
			"fallback_endpoint_url: failed on 'url'",
			"max_attempts: failed on 'min'",
			"timeout_secs: failed on 'min'",
			"max_concurrency: failed on 'min'",
			"max_concurrency_per_key: failed on 'min'",
			"rate_limit_max: failed on 'min'",
			"rate_limit_window_secs: failed on 'min'",
			"dedup_window_secs: failed on 'min'",
			"run_ttl_secs: failed on 'min'",
			"retry_strategy: failed on 'oneof'",
			"run_timeout_secs: failed on 'max'",
			"retry_priority_boost: failed on 'max'",
			"version_policy: failed on 'oneof'",
			"cron_overlap_policy: failed on 'oneof'",
			"debounce_window_secs: failed on 'min'",
			"batch_window_secs: failed on 'min'",
			"batch_max_size: failed on 'min'",
			"execution_mode: failed on 'oneof'",
			"poison_pill_threshold: failed on 'min'",
		})
	})

	t.Run("pointer to empty string is validated", func(t *testing.T) {
		t.Parallel()
		req := UpdateJobRequest{
			EndpointURL:           new(""),
			EndpointSigningSecret: new(""),
			VersionPolicy:         new(""),
		}
		err := validateUpdateJobRequestFields(req)
		requireValidationErrorDetails(t, err, []string{
			"endpoint_url: failed on 'url'",
			"endpoint_signing_secret: failed on 'min'",
			"version_policy: failed on 'oneof'",
		})
	})
}

func TestRequestValidatorsAcceptValidRequests(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
	}{
		{
			name: "create event source",
			err:  validateCreateEventSourceRequest(&CreateEventSourceRequest{ProjectID: "proj-1", Name: "src", SignatureAlgorithm: "hmac-sha256"}),
		},
		{
			name: "update event source",
			err:  validateUpdateEventSourceRequest(&UpdateEventSourceRequest{SignatureAlgorithm: new("stripe-v1")}),
		},
		{
			name: "subscribe to event source",
			err:  validateSubscribeToEventSourceRequest(&SubscribeToEventSourceRequest{TargetType: "pipeline", TargetID: "wf-1"}),
		},
		{
			name: "create pipeline",
			err:  validateCreatePipelineRequest(&createPipelineRequest{ProjectID: "proj-1", Name: "wf", Slug: "wf", VersionPolicy: "minor"}),
		},
		{
			name: "update pipeline",
			err:  validateUpdatePipelineRequest(&updatePipelineRequest{VersionPolicy: new("latest")}),
		},
		{
			name: "dry run pipeline",
			err:  validateDryRunPipelineRequest(&dryRunPipelineRequest{Steps: []pipelineStepRequest{{StepRef: "a"}}}),
		},
		{
			name: "create canary deployment",
			err:  validateCreateCanaryDeploymentRequest(&CreateCanaryDeploymentRequest{PipelineID: "wf-1", SourceVersion: 1, TargetVersion: 2, TrafficPct: 100}),
		},
		{
			name: "update canary",
			err:  validateUpdateCanaryRequest(&UpdateCanaryRequest{TrafficPct: 0}),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, tc.err)
		})
	}
}

func TestEventSourceRequestValidationPaths(t *testing.T) {
	t.Parallel()

	t.Run("create missing required fields", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/event-sources", `{}`))
		requireValidationEnvelope(t, w, []string{
			"project_id: failed on 'required'",
			"name: failed on 'required'",
		})
	})

	t.Run("create rejects unknown signature algorithm", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/event-sources",
			`{"project_id":"proj-1","name":"src","signature_algorithm":"md5"}`))
		requireValidationEnvelope(t, w, []string{"signature_algorithm: failed on 'oneof'"})
	})

	t.Run("create accepts a valid request", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			CreateEventSourceFunc: func(_ context.Context, src *domain.EventSource) error {
				src.ID = "src-1"
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/event-sources",
			`{"project_id":"proj-1","name":"src","signature_algorithm":"hmac-sha256"}`))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	})

	t.Run("update rejects unknown signature algorithm", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/event-sources/src-1",
			`{"signature_algorithm":"md5"}`, "proj-1"))
		requireValidationEnvelope(t, w, []string{"signature_algorithm: failed on 'oneof'"})
	})

	t.Run("update accepts a valid request", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			UpdateEventSourceFunc: func(_ context.Context, _, _ string, _ map[string]any) error {
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/event-sources/src-1",
			`{"name":"renamed"}`, "proj-1"))
		require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	})

	t.Run("subscribe missing required fields", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/event-sources/src-1/subscribe", `{}`))
		requireValidationEnvelope(t, w, []string{
			"target_type: failed on 'required'",
			"target_id: failed on 'required'",
		})
	})

	t.Run("subscribe rejects unknown target type", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/event-sources/src-1/subscribe",
			`{"target_type":"queue","target_id":"job-1"}`))
		requireValidationEnvelope(t, w, []string{"target_type: failed on 'oneof'"})
	})

	t.Run("subscribe accepts a valid request", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetEventSourceFunc: func(_ context.Context, sourceID, projectID string) (*domain.EventSource, error) {
				return &domain.EventSource{ID: sourceID, ProjectID: projectID, Name: "src", Enabled: true}, nil
			},
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true}, nil
			},
			CreateEventSubscriptionFunc: func(_ context.Context, sub *domain.EventSubscription) error {
				sub.ID = "sub-1"
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/event-sources/src-1/subscribe",
			`{"target_type":"job","target_id":"job-1"}`, "proj-1"))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	})
}

func TestPipelineRequestValidationPaths(t *testing.T) {
	t.Parallel()

	t.Run("create reports all invalid fields", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines",
			`{"version_policy":"edge"}`))
		requireValidationEnvelope(t, w, []string{
			"project_id: failed on 'required'",
			"name: failed on 'required'",
			"slug: failed on 'required'",
			"version_policy: failed on 'oneof'",
		})
	})

	t.Run("create accepts a valid request", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			CreatePipelineFunc: func(_ context.Context, wf *domain.Pipeline, _ ...domain.PipelineStep) error {
				wf.ID = "wf-1"
				return nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines",
			`{"project_id":"proj-1","name":"wf","slug":"wf","version_policy":"minor","steps":[{"job_id":"job-1","step_ref":"s1"}]}`))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	})

	t.Run("update rejects invalid version policy before loading the workflow", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1",
			`{"version_policy":"edge"}`))
		requireValidationEnvelope(t, w, []string{"version_policy: failed on 'oneof'"})
	})

	t.Run("update accepts a valid request", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ProjectID: "proj-1", ID: id, Name: "wf", Slug: "wf", Enabled: true}, nil
			},
			UpdatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
				return nil
			},
			ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
				return nil, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1",
			`{"version_policy":"minor"}`))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	})

	t.Run("dry run requires steps before loading the workflow", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/dry-run", `{}`))
		requireValidationEnvelope(t, w, []string{"steps: failed on 'required'"})
	})

	t.Run("dry run accepts a valid request", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/dry-run",
			`{"steps":[{"job_id":"job-1","step_ref":"a"}]}`))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	})

	t.Run("trigger accepts a valid request", func(t *testing.T) {
		t.Parallel()
		trigger := &mockPipelineTrigger{
			triggerPipelineFn: func(_ context.Context, pipelineID, projectID string, _ json.RawMessage, triggeredBy string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
				require.Equal(t, "manual", triggeredBy)
				return &domain.PipelineRun{ID: "wr-1", PipelineID: pipelineID, ProjectID: projectID, Status: domain.WfStatusRunning}, nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ProjectID: "proj-1", ID: id, Enabled: true}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/trigger",
			`{"project_id":"proj-1","labels":{"env":"prod"}}`))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	})
}

func TestCanaryRequestValidationPaths(t *testing.T) {
	t.Parallel()

	t.Run("create missing required fields", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/canary-deployments", `{}`))
		requireValidationEnvelope(t, w, []string{
			"pipeline_id: failed on 'required'",
			"source_version: failed on 'required'",
			"target_version: failed on 'required'",
		})
	})

	t.Run("create rejects out of range fields", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/canary-deployments",
			`{"pipeline_id":"wf-1","source_version":-1,"target_version":-1,"traffic_pct":-1}`))
		requireValidationEnvelope(t, w, []string{
			"source_version: failed on 'min'",
			"target_version: failed on 'min'",
			"traffic_pct: failed on 'min'",
		})

		w = httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/canary-deployments",
			`{"pipeline_id":"wf-1","source_version":1,"target_version":2,"traffic_pct":101}`))
		requireValidationEnvelope(t, w, []string{"traffic_pct: failed on 'max'"})
	})

	t.Run("create accepts a valid request", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, newPipelineIsolationStore(), &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/canary-deployments",
			`{"pipeline_id":"wf-a","source_version":1,"target_version":2,"traffic_pct":10}`, projectA))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	})

	t.Run("update rejects out of range traffic", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1/canary",
			`{"traffic_pct":-1}`))
		requireValidationEnvelope(t, w, []string{"traffic_pct: failed on 'min'"})

		w = httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1/canary",
			`{"traffic_pct":101}`))
		requireValidationEnvelope(t, w, []string{"traffic_pct: failed on 'max'"})
	})

	t.Run("update accepts a valid request", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, newPipelineIsolationStore(), &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/pipelines/wf-a/canary",
			`{"traffic_pct":50}`, projectA))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	})
}

func TestJobRequestValidationPaths(t *testing.T) {
	t.Parallel()

	t.Run("create missing required fields", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs", `{}`))
		requireValidationEnvelope(t, w, []string{
			"project_id: failed on 'required'",
			"name: failed on 'required'",
			"slug: failed on 'required'",
		})
	})

	t.Run("create rejects invalid bounds and formats", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs",
			`{"project_id":"proj-1","name":"job","slug":"job","endpoint_url":"not a url","retry_priority_boost":11,"poison_pill_threshold":0}`))
		requireValidationEnvelope(t, w, []string{
			"endpoint_url: failed on 'url'",
			"retry_priority_boost: failed on 'max'",
			"poison_pill_threshold: failed on 'min'",
		})
	})

	t.Run("create accepts a valid request", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			CreateJobFunc: func(_ context.Context, job *domain.Job) error {
				job.ID = "job-1"
				job.Version = 1
				job.CreatedAt = time.Now()
				job.UpdatedAt = time.Now()
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs",
			`{"project_id":"proj-1","name":"job","slug":"job","endpoint_url":"https://example.com/hook","retry_priority_boost":5}`))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	})

	t.Run("batch create still validates each item", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/batch",
			`{"jobs":[{"project_id":"","name":"","slug":""}]}`))
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		var resp BatchCreateJobsResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		require.Len(t, resp.Errors, 1)
		assert.Equal(t, "validation failed", resp.Errors[0].Message)
	})

	t.Run("update rejects invalid tags before loading the job", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/jobs/job-1",
			`{"retry_priority_boost":11}`))
		requireValidationEnvelope(t, w, []string{"retry_priority_boost: failed on 'max'"})

		w = httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/jobs/job-1",
			`{"endpoint_signing_secret":""}`))
		requireValidationEnvelope(t, w, []string{"endpoint_signing_secret: failed on 'min'"})
	})

	t.Run("update accepts a valid request", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{
					ID:            id,
					ProjectID:     "proj-1",
					Name:          "Old Name",
					Slug:          "job",
					EndpointURL:   "https://example.com",
					Enabled:       true,
					TimeoutSecs:   60,
					ExecutionMode: domain.ExecutionModeHTTP,
					Queue:         defaultJobQueueName,
				}, nil
			},
			UpdateJobFunc: func(_ context.Context, _ store.TenantScope, _ *domain.Job) error {
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/jobs/job-1",
			`{"name":"Updated Name","retry_priority_boost":5}`))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	})
}
