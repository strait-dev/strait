package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// TestPipeline_VersionPublishConcurrent fires concurrent pipeline update
// requests that each bump the version, verifying no panics or data corruption.
func TestPipeline_VersionPublishConcurrent(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	version := 1
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, _ string) (*domain.Pipeline, error) {
			mu.Lock()
			defer mu.Unlock()
			return &domain.Pipeline{
				ID:        "wf-conc",
				ProjectID: "proj-1",
				Name:      "wf",
				Slug:      "wf",
				Enabled:   true,
				Version:   version,
			}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, wf *domain.Pipeline) error {
			mu.Lock()
			defer mu.Unlock()
			version++
			wf.Version = version
			return nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
			return nil, nil
		},
		CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
			return nil
		},
		DeleteStepsByPipelineFunc: func(_ context.Context, _ string) error {
			return nil
		},
		CreatePipelineStepFunc: func(_ context.Context, _ *domain.PipelineStep) error {
			return nil
		},
		CountActivePipelineRunsByVersionFunc: func(_ context.Context, _ string, _ string) (int, error) {
			return 0, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)

	wg := tasks.New(t)
	for range 5 {
		wg.Go(func() {
			w := httptest.NewRecorder()
			body := `{"name":"wf-updated","steps":[{"job_id":"job-1","step_ref":"s1"}]}`
			srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-conc", body))
			_ = w.Code
		})
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	require.GreaterOrEqual(t, version,
		2)
}

// TestPipeline_StepApprovalWithoutPermission verifies that approving a pipeline
// step without the pipeline callback configured returns a 503.
func TestPipeline_StepApprovalWithoutPermission(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{
				ID:        "wr-1",
				ProjectID: "proj-1",
				Status:    domain.WfStatusRunning,
			}, nil
		},
	}
	// No pipeline engine or callback set.
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/step-a/approve", `{}`))
	require.Equal(t, http.StatusServiceUnavailable,

		w.
			Code)
}

// TestPipeline_CancelRunningPipeline verifies that canceling an active pipeline
// run succeeds and cascades to step runs and job runs.
func TestPipeline_CancelRunningPipeline(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{
				ID:        "wr-active",
				ProjectID: "proj-1",
				Status:    domain.WfStatusRunning,
			}, nil
		},
	}
	var ended []string
	callback := &mockPipelineTrigger{
		endRunsFn: func(_ context.Context, _ store.ProjectScope, ids []string, end domain.PipelineRunEnd) ([]string, error) {
			assert.Equal(t, domain.WfStatusCanceled, end.Status)
			ended = ids
			return ids, nil
		},
	}
	srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, &mockPublisher{}, callback, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/pipeline-runs/wr-active", ""))
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, []string{"wr-active"}, ended)
}

// TestPipeline_TriggerDisabledPipeline verifies that triggering a disabled
// pipeline returns a 409 conflict.
func TestPipeline_TriggerDisabledPipeline(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, _ string) (*domain.Pipeline, error) {
			return &domain.Pipeline{
				ID:        "wf-disabled",
				ProjectID: "proj-1",
				Enabled:   false,
			}, nil
		},
	}
	trigger := &mockPipelineTrigger{}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)
	w := httptest.NewRecorder()
	body := `{"project_id":"proj-1","payload":{"key":"val"}}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-disabled/trigger", body))
	require.Equal(t, http.StatusConflict,

		w.Code)
	require.Contains(
		t, w.Body.
			String(), "disabled")
}

// TestPipeline_StepOverrideInjection_PIPE064 verifies that a step_ref with malicious
// characters is handled safely by the create pipeline endpoint.
func TestPipeline_StepOverrideInjection_PIPE064(t *testing.T) {
	t.Parallel()

	malicious := []string{
		"'; DROP TABLE pipelines; --",
		"<script>alert(1)</script>",
		"step\x00ref",
		strings.Repeat("a", 10000),
		"../../../etc/passwd",
	}

	for _, ref := range malicious {
		t.Run(ref[:min(len(ref), 20)], func(t *testing.T) {
			t.Parallel()
			srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
			w := httptest.NewRecorder()
			body := fmt.Sprintf(`{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"job_id":"job-1","step_ref":%s}]}`, mustJSON(t, ref))
			srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
			require.NotEqual(t, http.StatusInternalServerError,

				w.Code)

			// Should either reject or handle safely; no panic.
		})
	}
}

// TestPipeline_PayloadSchemaBypass verifies that triggering a pipeline with a
// payload that does not match expected types is rejected or handled gracefully.
func TestPipeline_PayloadSchemaBypass(t *testing.T) {
	t.Parallel()

	payloads := []string{
		`"just a string"`,
		`12345`,
		`true`,
		`[1,2,3]`,
		`null`,
	}

	for _, payload := range payloads {
		t.Run(payload, func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{
				GetPipelineFunc: func(_ context.Context, _ string) (*domain.Pipeline, error) {
					return &domain.Pipeline{
						ID:        "wf-schema",
						ProjectID: "proj-1",
						Enabled:   true,
						Version:   1,
					}, nil
				},
				ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
					return []domain.PipelineStep{{StepRef: "s1", JobID: "job-1"}}, nil
				},
			}
			trigger := &mockPipelineTrigger{
				triggerPipelineFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
					return &domain.PipelineRun{ID: "wr-1", Status: domain.WfStatusPending}, nil
				},
			}
			srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)
			w := httptest.NewRecorder()
			body := fmt.Sprintf(`{"project_id":"proj-1","payload":%s}`, payload)
			srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-schema/trigger", body))
			// No panic is the success condition.
			_ = w.Code
		})
	}
}

// TestPipeline_ConcurrentApprovalDecision_PIPE117 fires concurrent approve requests for
// the same step to verify at most one succeeds.
func TestPipeline_ConcurrentApprovalDecision_PIPE117(t *testing.T) {
	t.Parallel()

	var approveCount atomic.Int64
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{
				ID:        "wr-appr",
				ProjectID: "proj-1",
				Status:    domain.WfStatusRunning,
			}, nil
		},
		GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", StepRef: "step-a", Status: domain.StepCompleted}, nil
		},
		GetPipelineStepApprovalByStepRunIDFunc: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
			return &domain.PipelineStepApproval{}, nil
		},
	}
	wfCallback := &mockPipelineTrigger{
		approveStepFn: func(_ context.Context, _, _, _ string) error {
			count := approveCount.Add(1)
			if count > 1 {
				return errors.New("step already approved")
			}
			return nil
		},
	}
	srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, wfCallback, wfCallback)

	wg := tasks.New(t)
	codes := make([]int, 5)
	for i := range 5 {
		wg.Go(func() {
			w := httptest.NewRecorder()
			req := authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-appr/steps/step-a/approve", `{}`)
			req.Header.Set("X-Actor", "user-1")
			srv.ServeHTTP(w, req)
			codes[i] = w.Code
		})
	}
	wg.Wait()

	successes := 0
	for _, code := range codes {
		if code == http.StatusOK {
			successes++
		}
	}
	require.LessOrEqual(t, successes,
		1)
}

// TestPipeline_TimelineQueryInjection passes adversarial query parameters to
// the timeline endpoint to ensure they do not cause panics or SQL injection.
func TestPipeline_TimelineQueryInjection(t *testing.T) {
	t.Parallel()

	injections := []string{
		"wr-1';DROP-TABLE-pipeline_runs;--",
		"wr-1%00",
		strings.Repeat("a", 5000),
		"wr-1\";SELECT-*-FROM-pg_shadow;--",
	}

	for _, id := range injections {
		t.Run(id[:min(len(id), 30)], func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{
				GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
					return nil, store.ErrPipelineRunNotFound
				},
			}
			srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/"+id+"/timeline", ""))
			require.NotEqual(t, http.StatusInternalServerError,

				w.Code)

			// We expect 404 since the mock always returns not found.
		})
	}
}

// TestPipeline_LabelInjection verifies that SQL/HTML in pipeline run labels is
// handled safely by the trigger endpoint.
func TestPipeline_LabelInjection(t *testing.T) {
	t.Parallel()

	labels := map[string]string{
		"<script>alert(1)</script>": "val",
		"key":                       "'; DROP TABLE labels; --",
		"key\x00null":               "value",
	}

	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, _ string) (*domain.Pipeline, error) {
			return &domain.Pipeline{
				ID:        "wf-labels",
				ProjectID: "proj-1",
				Enabled:   true,
				Version:   1,
			}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "s1", JobID: "job-1"}}, nil
		},
		CreatePipelineRunLabelsFunc: func(_ context.Context, _ string, _ map[string]string) error {
			return nil
		},
	}
	trigger := &mockPipelineTrigger{
		triggerPipelineFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", Status: domain.WfStatusPending}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, &mockPublisher{}, trigger)

	labelsJSON, err := json.Marshal(labels)
	require.NoError(t, err)

	w := httptest.NewRecorder()
	body := fmt.Sprintf(`{"project_id":"proj-1","labels":%s}`, string(labelsJSON))
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-labels/trigger", body))
	require.NotEqual(t, http.StatusInternalServerError,

		w.Code)

	// No panic is the main assertion; the endpoint may succeed or reject invalid labels.
}

// FuzzPipelineTrigger fuzzes the trigger payload for a pipeline.
func FuzzPipelineTrigger(f *testing.F) {
	f.Add(`{"project_id":"proj-1","payload":{"key":"val"}}`)
	f.Add(`{"project_id":"","payload":null}`)
	f.Add(`{}`)
	f.Add(`{"project_id":"proj-1","triggered_by":"` + strings.Repeat("x", 500) + `"}`)

	f.Fuzz(func(t *testing.T, body string) {
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return &domain.Pipeline{
					ID:        "wf-fuzz",
					ProjectID: "proj-1",
					Enabled:   true,
					Version:   1,
				}, nil
			},
			ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return nil, nil
			},
		}
		trigger := &mockPipelineTrigger{
			triggerPipelineFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: "wr-fuzz"}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-fuzz/trigger", body))
		// No panic is the success condition.
		_ = w.Code
	})
}

// mustJSON marshals a value to JSON for embedding in test request bodies.
func mustJSON(tb testing.TB, v any) string {
	tb.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		tb.Fatalf("mustJSON: %v", err)
	}
	return string(b)
}

// atomic import alias to avoid conflict with sync/atomic.
var _ = store.ErrPipelineNotFound
