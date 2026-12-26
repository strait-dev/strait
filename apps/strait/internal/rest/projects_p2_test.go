package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

func TestProjectLimitsAreReadOnlyForProjectCallers(t *testing.T) {
	t.Parallel()

	const rawKey = "strait_project_limits_key_for_testing_01"
	adminKey := &domain.APIKey{
		ID: "key-limits", ProjectID: "proj-1", Name: "admin", KeyHash: hashAPIKey(rawKey),
		KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.PermissionAll},
	}

	t.Run("PROJ-019 a project key cannot raise the export cap", func(t *testing.T) {
		t.Parallel()
		// No settings write or export cap func is set, so a request that
		// reached either store call would panic the mock.
		srv := accKeyServer(t, adminKey, &APIStoreMock{})

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, accAdminKeyRequest(rawKey, http.MethodPatch, "/v2/instance/projects/proj-1/audit-export-cap", `{"row_cap":99999999}`))
		assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	})

	t.Run("REC-085 a record retention under a year is refused and nothing is written", func(t *testing.T) {
		t.Parallel()
		var writes []domain.ProjectSettingsPatch
		srv := newTestServer(t, withProjectOrgs(&APIStoreMock{
			UpdateProjectSettingsFunc: func(_ context.Context, _ store.ProjectScope, patch domain.ProjectSettingsPatch) error {
				writes = append(writes, patch)
				return nil
			},
			GetProjectSettingsFunc: func(_ context.Context, scope store.ProjectScope) (domain.ProjectSettings, error) {
				return domain.DefaultProjectSettings(scope.ProjectID()), nil
			},
		}, map[string]string{"proj-1": "org-A"}), nil, nil)
		change := func(body string) int {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, internalSecretRequestWithProject(http.MethodPatch, "/v2/settings/general", body, "proj-1"))
			return w.Code
		}
		for _, days := range []string{"-1", "0", "1", "364", "36501"} {
			assert.Equal(t, http.StatusBadRequest, change(`{"retention_record_days":`+days+`}`), days)
		}
		assert.Empty(t, writes)
		assert.Equal(t, http.StatusOK, change(`{"retention_record_days":365}`))
		assert.Equal(t, http.StatusOK, change(`{"retention_record_forever":true}`))
		assert.Len(t, writes, 2)
	})

	t.Run("PROJ-019 retention above the configured limit is refused and nothing is written", func(t *testing.T) {
		t.Parallel()
		var writes atomic.Int32
		ms := withProjectOrgs(&APIStoreMock{
			UpdateProjectSettingsFunc: func(context.Context, store.ProjectScope, domain.ProjectSettingsPatch) error {
				writes.Add(1)
				return nil
			},
		}, map[string]string{"proj-1": "org-A"})
		srv := NewServer(ServerDeps{
			Config:         &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
			Store:          ms,
			Queue:          &mockQueue{},
			RetentionLimit: fixedRetention{runs: 30, record: 400},
		})
		closeOnCleanup(t, srv)

		for _, body := range []string{
			`{"retention_runs_days":31}`,
			`{"retention_dead_letter_days":31}`,
			`{"retention_record_days":401}`,
			`{"retention_record_forever":true}`,
		} {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, internalSecretRequestWithProject(http.MethodPatch, "/v2/settings/general", body, "proj-1"))
			assert.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", body, w.Body.String())
		}
		assert.Zero(t, writes.Load())

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, internalSecretRequestWithProject(http.MethodPatch, "/v2/settings/general",
			`{"retention_runs_days":30,"retention_record_days":400}`, "proj-1"))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.EqualValues(t, 1, writes.Load())
	})

	t.Run("PROJ-019 the settings route writes the key lifetime only and refuses a limit field", func(t *testing.T) {
		t.Parallel()
		var writes []domain.ProjectSettingsPatch
		ms := withProjectOrgs(&APIStoreMock{
			UpdateProjectSettingsFunc: func(_ context.Context, _ store.ProjectScope, patch domain.ProjectSettingsPatch) error {
				writes = append(writes, patch)
				return nil
			},
			GetProjectSettingsFunc: func(_ context.Context, _ store.ProjectScope) (domain.ProjectSettings, error) {
				return domain.ProjectSettings{MaxKeyLifetimeDays: 30}, nil
			},
		}, map[string]string{"proj-1": "org-A"})
		srv := newUsageTestServer(t, ms, &mockCostService{})

		for _, limit := range []string{
			"max_jobs", "max_workers", "max_workers_per_key", "worker_messages_per_second", "serve_callbacks_per_second",
			"retention_days", "rate_limit_per_minute", "max_members",
		} {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, apiKeyRequest(http.MethodPatch, "/v2/settings/general", `{"max_key_lifetime_days":30,"`+limit+`":999999}`, "proj-1"))
			require.Equal(t, http.StatusUnprocessableEntity, w.Code, "%s: %s", limit, w.Body.String())
		}
		require.Empty(t, writes)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, apiKeyRequest(http.MethodPatch, "/v2/settings/general", `{"max_key_lifetime_days":30}`, "proj-1"))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		lifetime := 30
		assert.Equal(t, []domain.ProjectSettingsPatch{{MaxKeyLifetimeDays: &lifetime}}, writes, "only the key lifetime is written")
	})
}

type fixedRetention struct{ runs, record int }

func (f fixedRetention) RetentionDays(_ string, kind usage.RetentionKind) (int, bool) {
	if kind == usage.RetentionRecord {
		return f.record, true
	}
	return f.runs, true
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
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/environments/",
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
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/environments/env-1", `{"slug":"production"}`, "proj-1"))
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
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/environments/",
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
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/environments/", body, "proj-1"))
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
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/environments/env-1",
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
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/environments/",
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
			ListEnvironmentsFunc: func(_ context.Context, _ store.TenantScope, _ int, _ *domain.PageCursor) ([]domain.Environment, error) {
				return nil, nil
			},
			CreateJobSecretFunc: func(_ context.Context, _ store.TenantScope, _ *domain.JobSecret) error {
				return store.ErrJobSecretExists
			},
		}
		srv := newTestServerWithEncryption(t, ms, &mockQueue{})

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/secrets",
			`{"project_id":"proj-1","secret_key":"API_TOKEN","value":"hunter2-super-secret","environment":"production"}`, "proj-1"))
		require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
		assert.NotContains(t, strings.ToLower(w.Body.String()), "hunter2-super-secret", "the conflict response must not echo the value")
	})
}
