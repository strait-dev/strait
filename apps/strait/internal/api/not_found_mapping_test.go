package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// TestStoreFailureIsNotAnsweredAsNotFound pins that only a missing row answers
// 404. A lookup that failed says nothing about whether the row exists, so it is
// a server error with its cause logged.
func TestStoreFailureIsNotAnsweredAsNotFound(t *testing.T) {
	t.Parallel()

	const projectID = "project-not-found"
	pipelineRun := func(context.Context, string) (*domain.PipelineRun, error) {
		return &domain.PipelineRun{ID: "wfr-1", PipelineID: "wf-1", ProjectID: projectID, Status: domain.WfStatusFailed}, nil
	}
	ownPipeline := func(context.Context, string) (*domain.Pipeline, error) {
		return &domain.Pipeline{ID: "wf-1", ProjectID: projectID}, nil
	}
	delivery := func(context.Context, string, string) (*domain.WebhookDelivery, error) {
		return &domain.WebhookDelivery{ID: "d-1", JobID: "job-1", ProjectID: projectID, Status: domain.WebhookStatusFailed}, nil
	}
	apiKey := func(context.Context, store.ProjectScope, string) (*domain.APIKey, error) {
		return &domain.APIKey{ID: "key-1", ProjectID: projectID}, nil
	}

	type lookup struct {
		name     string
		method   string
		path     string
		body     string
		notFound error
		failing  func(m *APIStoreMock, err error)
	}
	pipelineRunRead := func(name, method, suffix string) lookup {
		return lookup{
			name: name, method: method, path: "/v1/pipeline-runs/wfr-1" + suffix, notFound: store.ErrPipelineRunNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetPipelineRunFunc = func(context.Context, string) (*domain.PipelineRun, error) { return nil, err }
			},
		}
	}
	pipelineRead := func(name, method, suffix string) lookup {
		return lookup{
			name: name, method: method, path: "/v1/pipelines/wf-1" + suffix, notFound: store.ErrPipelineNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetPipelineFunc = func(context.Context, string) (*domain.Pipeline, error) { return nil, err }
			},
		}
	}
	versionRead := func(name, suffix string) lookup {
		return lookup{
			name: name, method: http.MethodGet, path: "/v1/pipelines/wf-1" + suffix, notFound: store.ErrPipelineVersionNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetPipelineFunc = ownPipeline
				m.GetPipelineVersionByVersionIDFunc = func(context.Context, string, string) (*domain.PipelineVersion, error) { return nil, err }
			},
		}
	}
	deliveryRead := func(name, method, suffix string) lookup {
		return lookup{
			name: name, method: method, path: "/v1/webhooks/deliveries/d-1" + suffix, notFound: store.ErrWebhookDeliveryNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetWebhookDeliveryFunc = func(context.Context, string, string) (*domain.WebhookDelivery, error) { return nil, err }
			},
		}
	}
	deliveryJobRead := func(name, method, suffix string) lookup {
		return lookup{
			name: name, method: method, path: "/v1/webhooks/deliveries/d-1" + suffix, notFound: store.ErrJobNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetWebhookDeliveryFunc = delivery
				m.GetJobFunc = func(context.Context, string) (*domain.Job, error) { return nil, err }
			},
		}
	}

	lookups := []lookup{
		{
			name: "revoke api key", method: http.MethodDelete, path: "/v1/api-keys/key-1", notFound: store.ErrAPIKeyNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetAPIKeyByIDFunc = func(context.Context, store.ProjectScope, string) (*domain.APIKey, error) { return nil, err }
			},
		},
		{
			name: "revoke api key write", method: http.MethodDelete, path: "/v1/api-keys/key-1", notFound: store.ErrAPIKeyNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetAPIKeyByIDFunc = apiKey
				m.RevokeAPIKeyFunc = func(context.Context, store.ProjectScope, string) error { return err }
			},
		},
		{
			name: "rotate api key", method: http.MethodPost, path: "/v1/api-keys/key-1/rotate", body: `{}`, notFound: store.ErrAPIKeyNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetAPIKeyByIDFunc = func(context.Context, store.ProjectScope, string) (*domain.APIKey, error) { return nil, err }
			},
		},
		{
			name: "batch operation", method: http.MethodGet, path: "/v1/batch-operations/b-1", notFound: store.ErrBatchOperationNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetBatchOperationFunc = func(context.Context, store.TenantScope, string) (*domain.BatchOperation, error) { return nil, err }
			},
		},
		{
			name: "worker", method: http.MethodGet, path: "/v1/workers/w-1", notFound: store.ErrWorkerNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetWorkerFunc = func(context.Context, string, string) (*domain.Worker, error) { return nil, err }
			},
		},
		pipelineRead("simulate pipeline", http.MethodPost, "/simulate"),
		pipelineRead("canary status", http.MethodGet, "/canary"),
		pipelineRead("list pipeline runs", http.MethodGet, "/runs"),
		versionRead("version diff", "/versions/v-1/diff/v-2"),
		versionRead("version impact", "/versions/v-1/impact"),
		pipelineRunRead("pipeline run debug", http.MethodGet, "/debug"),
		pipelineRunRead("compare pipeline runs", http.MethodGet, "/compare/wfr-2"),
		pipelineRunRead("compensate", http.MethodPost, "/compensate"),
		pipelineRunRead("compensation plan", http.MethodGet, "/compensation-plan"),
		pipelineRunRead("pipeline run graph", http.MethodGet, "/graph"),
		pipelineRunRead("retry step", http.MethodPost, "/steps/a/retry"),
		pipelineRunRead("replay subtree", http.MethodPost, "/steps/a/replay-subtree"),
		{
			name: "retry step lookup", method: http.MethodPost, path: "/v1/pipeline-runs/wfr-1/steps/a/retry", notFound: store.ErrPipelineStepRunNotFound,
			failing: func(m *APIStoreMock, err error) {
				m.GetPipelineRunFunc = pipelineRun
				m.GetStepRunByPipelineRunAndRefFunc = func(context.Context, string, string) (*domain.PipelineStepRun, error) { return nil, err }
			},
		},
		deliveryRead("get delivery", http.MethodGet, ""),
		deliveryRead("retry delivery", http.MethodPost, "/retry"),
		deliveryRead("replay delivery", http.MethodPost, "/replay"),
		deliveryJobRead("get delivery job", http.MethodGet, ""),
		deliveryJobRead("retry delivery job", http.MethodPost, "/retry"),
		deliveryJobRead("replay delivery job", http.MethodPost, "/replay"),
	}

	answer := func(t *testing.T, l lookup, err error) *httptest.ResponseRecorder {
		t.Helper()
		m := &APIStoreMock{}
		l.failing(m, err)
		srv := NewServer(ServerDeps{
			Config:           &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
			Store:            m,
			Queue:            &mockQueue{},
			PipelineCallback: &mockPipelineTrigger{},
			PipelineEngine:   &mockPipelineTrigger{},
		})
		closeOnCleanup(t, srv)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedProjectRequest(l.method, l.path, l.body, projectID))
		return rec
	}

	for _, l := range lookups {
		t.Run("REST-251 a failed lookup is a server error: "+l.name, func(t *testing.T) {
			t.Parallel()

			rec := answer(t, l, errors.New("connection reset by peer"))

			assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), "connection reset")
		})
		t.Run("REST-252 a missing row is not found: "+l.name, func(t *testing.T) {
			t.Parallel()

			rec := answer(t, l, l.notFound)

			assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		})
	}
}
