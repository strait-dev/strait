package api

import (
	"context"
	"errors"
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

func TestProjectLimitsAreReadOnlyForProjectCallers(t *testing.T) {
	t.Parallel()

	const rawKey = "strait_project_limits_key_for_testing_01"
	adminKey := &domain.APIKey{
		ID: "key-limits", ProjectID: "proj-1", Name: "admin", KeyHash: hashAPIKey(rawKey),
		KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.ScopeAll},
	}

	t.Run("PROJ-019 a project key cannot raise audit retention or the export cap", func(t *testing.T) {
		t.Parallel()
		// No SetAuditRetentionDays or export cap func is set, so a request that
		// reached either store call would panic the mock.
		srv := accKeyServer(t, adminKey, &APIStoreMock{})

		for _, c := range []struct{ method, path, body string }{
			{http.MethodPut, "/v1/projects/proj-1/audit/retention", `{"days":99999}`},
			{http.MethodPut, "/v1/projects/proj-1/quotas/audit-export-cap", `{"row_cap":99999999}`},
		} {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, accAdminKeyRequest(rawKey, c.method, c.path, c.body))
			assert.Contains(t, []int{http.StatusUnauthorized, http.StatusForbidden}, w.Code, "%s %s: %s", c.method, c.path, w.Body.String())
		}
	})

	t.Run("PROJ-019 the settings route writes the key lifetime only and ignores limit fields", func(t *testing.T) {
		t.Parallel()
		var lifetimeWrites []int
		ms := withProjectOrgs(&APIStoreMock{
			UpdateProjectMaxKeyLifetimeDaysFunc: func(_ context.Context, _ string, days int) error {
				lifetimeWrites = append(lifetimeWrites, days)
				return nil
			},
			GetProjectQuotaFunc: func(_ context.Context, id string) (*store.ProjectQuota, error) {
				return &store.ProjectQuota{ProjectID: id, MaxKeyLifetimeDays: 30}, nil
			},
		}, map[string]string{"proj-1": "org-A"})
		srv := newUsageTestServer(t, ms, &mockCostService{})

		body := `{"max_key_lifetime_days":30,"max_jobs":999999,"retention_days":99999,"rate_limit_per_minute":999999,"max_members":999999}`
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, apiKeyRequest(http.MethodPut, "/v1/projects/proj-1/settings", body, "proj-1"))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, []int{30}, lifetimeWrites, "only the key lifetime is written")
		assert.NotContains(t, w.Body.String(), "999999")
	})
}

func TestEnvironmentSlugConflictP2(t *testing.T) {
	t.Parallel()

	t.Run("PROJ-024 a duplicate slug on create is SlugTaken (409), not a server error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			CreateEnvironmentFunc: func(_ context.Context, _ store.ProjectScope, _ *domain.Environment) error {
				return store.ErrEnvironmentSlugTaken
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/environments/",
			`{"project_id":"proj-1","name":"Staging","slug":"staging"}`, "proj-1"))
		require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "slug")
	})

	t.Run("PROJ-024 a slug change onto an existing slug is SlugTaken (409)", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetEnvironmentFunc: func(_ context.Context, tenant store.TenantScope, id string) (*domain.Environment, error) {
				projectID := tenant.ProjectID()
				return &domain.Environment{ID: id, ProjectID: projectID, Name: "Staging", Slug: "staging"}, nil
			},
			UpdateEnvironmentFunc: func(_ context.Context, _ store.TenantScope, _ *domain.Environment) error {
				return store.ErrEnvironmentSlugTaken
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/environments/env-1", `{"slug":"production"}`, "proj-1"))
		require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	})

	t.Run("PROJ-024 another store failure on create stays a server error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			CreateEnvironmentFunc: func(_ context.Context, _ store.ProjectScope, _ *domain.Environment) error {
				return errors.New("disk full")
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/environments/",
			`{"project_id":"proj-1","name":"Staging","slug":"staging"}`, "proj-1"))
		require.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestEnvironmentEndpointURLGuardP2(t *testing.T) {
	t.Parallel()

	blocked := []string{
		"http://169.254.169.254/latest/meta-data/",
		"http://127.0.0.1/callback",
		"http://10.0.0.1/callback",
		"http://localhost/webhook",
		"http://metadata.google.internal/computeMetadata/v1/",
		"not-a-url",
		"ftp://example.com/file",
	}

	t.Run("PROJ-038 an environment cannot store a private or malformed ENDPOINT_URL on create", func(t *testing.T) {
		t.Parallel()
		// CreateEnvironment is unset on the mock: a refused URL must never reach it.
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
		for _, endpoint := range blocked {
			body := `{"project_id":"proj-1","name":"Staging","slug":"staging","variables":{"ENDPOINT_URL":"` + endpoint + `"}}`
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/environments/", body, "proj-1"))
			assert.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", endpoint, w.Body.String())
			assert.Contains(t, w.Body.String(), "ENDPOINT_URL", endpoint)
		}
	})

	t.Run("PROJ-038 an environment cannot store a private or malformed ENDPOINT_URL on update", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetEnvironmentFunc: func(_ context.Context, tenant store.TenantScope, id string) (*domain.Environment, error) {
				projectID := tenant.ProjectID()
				return &domain.Environment{ID: id, ProjectID: projectID, Name: "Staging", Slug: "staging"}, nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		for _, endpoint := range blocked {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/environments/env-1",
				`{"variables":{"ENDPOINT_URL":"`+endpoint+`"}}`, "proj-1"))
			assert.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", endpoint, w.Body.String())
		}
	})

	t.Run("PROJ-038 a public https ENDPOINT_URL is accepted", func(t *testing.T) {
		t.Parallel()
		var stored map[string]string
		ms := &APIStoreMock{
			CreateEnvironmentFunc: func(_ context.Context, _ store.ProjectScope, env *domain.Environment) error {
				stored = env.Variables
				env.ID = "env-1"
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/environments/",
			`{"project_id":"proj-1","name":"Staging","slug":"staging","variables":{"ENDPOINT_URL":"https://api.example.com/jobs","OTHER":"x"}}`, "proj-1"))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Equal(t, "https://api.example.com/jobs", stored["ENDPOINT_URL"])
	})
}

func TestSecretDuplicateNameP2(t *testing.T) {
	t.Parallel()

	t.Run("PROJ-047 a duplicate secret name in the same scope is SecretExists (409) and echoes no value", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			ListEnvironmentsFunc: func(_ context.Context, _ store.TenantScope, _ int, _ *time.Time) ([]domain.Environment, error) {
				return nil, nil
			},
			CreateJobSecretFunc: func(_ context.Context, _ *domain.JobSecret) error {
				return store.ErrJobSecretExists
			},
		}
		srv := newTestServerWithEncryption(t, ms, &mockQueue{})

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/secrets",
			`{"project_id":"proj-1","secret_key":"API_TOKEN","value":"hunter2-super-secret","environment":"production"}`, "proj-1"))
		require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
		assert.NotContains(t, strings.ToLower(w.Body.String()), "hunter2-super-secret", "the conflict response must not echo the value")
	})
}
