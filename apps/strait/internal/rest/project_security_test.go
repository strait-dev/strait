package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// TestProject_ConcurrentCreationSameOrg verifies that concurrent project
// creation for the same org does not corrupt state when the advisory lock
// path is unavailable (no txPool).
func TestProject_ConcurrentCreationSameOrg(t *testing.T) {
	t.Parallel()

	var createCount atomic.Int32
	ms := &APIStoreMock{
		ProvisionProjectFunc: func(_ context.Context, p *domain.Project, _ func(context.Context) error) (bool, error) {
			createCount.Add(1)
			p.CreatedAt = time.Now()
			p.UpdatedAt = time.Now()
			return false, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	const goroutines = 20
	wg := tasks.New(t)
	for i := range goroutines {
		n := i
		wg.Go(func() {
			body := fmt.Sprintf(`{"organization_id":"org-race","name":"Project %d"}`, n)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", body))
			assert.False(
				t, w.Code != http.
					StatusCreated &&
					w.
						Code != http.StatusInternalServerError,
			)

			// Each request must return a valid HTTP status.
		})
	}
	wg.Wait()
	require.EqualValues(t, goroutines, createCount.
		Load())

	// Without txPool, all creates should succeed since there is no lock contention.
}

// recordingProjectLimit records the orgs it is asked about and rejects with err.
type recordingProjectLimit struct {
	orgs []string
	err  error
}

func (r *recordingProjectLimit) CheckProjectCreate(_ context.Context, orgID string) error {
	r.orgs = append(r.orgs, orgID)
	return r.err
}

// TestProject_OrgLimitEnforcement verifies that the project create limit seam
// is consulted with the target org and that its rejection blocks the insert.
func TestProject_OrgLimitEnforcement(t *testing.T) {
	t.Parallel()

	createCalls := 0
	ms := &APIStoreMock{
		// The store runs the limit check under the organization's creation lock
		// and writes nothing when it refuses.
		ProvisionProjectFunc: func(ctx context.Context, p *domain.Project, admit func(context.Context) error) (bool, error) {
			if err := admit(ctx); err != nil {
				return false, err
			}
			createCalls++
			p.CreatedAt = time.Now()
			p.UpdatedAt = time.Now()
			return false, nil
		},
	}
	limit := &recordingProjectLimit{}
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		},
		Store:        ms,
		Queue:        &mockQueue{},
		ProjectLimit: limit,
	})
	closeOnCleanup(t, srv)

	body := `{"organization_id":"org-limited","name":"Second Project"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", body))
	require.Equal(t, http.StatusCreated, w.Code)
	require.Equal(t, []string{"org-limited"}, limit.orgs)
	require.Equal(t, 1, createCalls)

	limit.err = huma.Error402PaymentRequired("project limit reached")
	w = httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", `{"organization_id":"org-limited","name":"Third"}`))
	require.Equal(t, http.StatusPaymentRequired, w.Code)
	require.Equal(t, 1, createCalls, "a rejected create must write nothing")

	limit.err = errors.New("limit store unavailable")
	w = httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", `{"organization_id":"org-limited","name":"Fourth"}`))
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.NotContains(t, w.Body.String(), "limit store unavailable", "seam internals must not reach the client")
	require.Equal(t, 1, createCalls)
}

// TestProject_NameInjection verifies that SQL and HTML injection in project
// names is stored as-is and returned safely in JSON.
func TestProject_NameInjection(t *testing.T) {
	t.Parallel()

	maliciousNames := []string{
		`'; DROP TABLE projects; --`,
		`<script>alert("xss")</script>`,
		`Robert'); DROP TABLE students;--`,
		`" OR 1=1 --`,
		`<img src=x onerror=alert(1)>`,
	}

	for _, name := range maliciousNames {
		label := name
		if len(label) > 20 {
			label = label[:20]
		}
		t.Run(label, func(t *testing.T) {
			t.Parallel()
			var storedName string
			ms := &APIStoreMock{
				ProvisionProjectFunc: func(_ context.Context, p *domain.Project, _ func(context.Context) error) (bool, error) {
					storedName = p.Name
					p.CreatedAt = time.Now()
					p.UpdatedAt = time.Now()
					return false, nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)

			bodyBytes := mustJSONBytes(t, map[string]string{
				"organization_id": "org-inj",
				"name":            name,
			})
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", string(bodyBytes)))
			require.Equal(t, http.StatusCreated,

				w.Code)
			require.Equal(t, name, storedName)

			var p domain.Project
			require.NoError(t, json.Unmarshal(w.Body.
				Bytes(),
				&p))
			require.Equal(t, name, p.Name)
		})
	}
}

// TestProject_SlugCollision_PROJ003 verifies behavior when the store returns a
// duplicate error on project creation.
func TestProject_SlugCollision_PROJ003(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		ProvisionProjectFunc: func(_ context.Context, _ *domain.Project, _ func(context.Context) error) (bool, error) {
			return false, errors.New("duplicate key value violates unique constraint")
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"organization_id":"org-1","name":"Duplicate"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", body))
	require.NotEqual(t, http.StatusCreated,

		w.Code)
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

// TestProject_QuotaManipulation verifies that the settings endpoint rejects
// requests from API keys that do not own the project.
func TestProject_QuotaManipulation(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID:        "key-1",
				ProjectID: "proj-1",
				Scopes:    []string{domain.PermissionProjectsManage},
			}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	// Try to access settings for a different project.
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/settings/general", nil)
	req.Header.Set("Authorization", "Bearer strait_testkey")
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusForbidden,

		w.Code)
}

// TestProject_SettingsUnknownField_PROJ018 verifies that a setting that does not exist is refused by its name.
func TestProject_SettingsUnknownField_PROJ018(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetProjectFunc: func(_ context.Context, tenant store.ProjectScope) (*domain.Project, error) {
			id := tenant.ProjectID()
			return &domain.Project{ID: id, OrgID: "org-1", Name: "Test"}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"default_region":"nonexistent-region-99"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v2/settings/general", body))
	require.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), "default_region: unknown field")
}

// TestProject_SettingsArbitraryJSON verifies that deeply nested or oversized
// JSON in project settings does not crash the server.
func TestProject_SettingsArbitraryJSON(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetProjectFunc: func(_ context.Context, tenant store.ProjectScope) (*domain.Project, error) {
			id := tenant.ProjectID()
			return &domain.Project{ID: id, OrgID: "org-1", Name: "Test"}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	// Build deeply nested JSON.
	nested := `{"preferences":` + strings.Repeat(`{"a":`, 50) + `"deep"` + strings.Repeat(`}`, 51)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v2/settings/general", nested))
	require.NotEqual(t, 0, w.Code)

	// Server must not panic; any HTTP status is acceptable.
}

// TestProject_DeleteWithActiveResources verifies that deleting a project
// succeeds at the API layer when the store permits it.
func TestProject_DeleteWithActiveResources(t *testing.T) {
	t.Parallel()

	var deletedID string
	ms := &APIStoreMock{
		DeleteProjectFunc: func(_ context.Context, tenant store.ProjectScope) error {
			id := tenant.ProjectID()
			deletedID = id
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v2/projects/proj-active", ""))
	require.Equal(t, http.StatusNoContent,

		w.Code)
	require.Equal(t, "proj-active",
		deletedID,
	)
}

// FuzzProjectName fuzzes project names to verify that the API handles
// arbitrary strings without panicking.
func FuzzProjectName(f *testing.F) {
	f.Add("Normal Name")
	f.Add("")
	f.Add("X")
	f.Add(strings.Repeat("A", 10000))
	f.Add("'; DROP TABLE projects; --")
	f.Add("<script>alert(1)</script>")
	f.Add("name\x00with\x00nulls")
	f.Add("\xc0\xc1invalid-utf8")

	f.Fuzz(func(t *testing.T, name string) {
		ms := &APIStoreMock{
			ProvisionProjectFunc: func(_ context.Context, p *domain.Project, _ func(context.Context) error) (bool, error) {
				p.CreatedAt = time.Now()
				p.UpdatedAt = time.Now()
				return false, nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		bodyBytes, err := json.Marshal(map[string]string{
			"organization_id": "org-fuzz",
			"name":            name,
		})
		if err != nil {
			return
		}

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", string(bodyBytes)))

		// Must not panic. Short or invalid names may be rejected by validation.
		if !utf8.ValidString(name) || len(name) < 2 {
			if w.Code == http.StatusCreated {
				t.Logf("note: accepted name of length %d", len(name))
			}
		}
	})
}

// FuzzProjectSettings fuzzes the settings JSON payload to verify the
// server does not panic on arbitrary input.
func FuzzProjectSettings(f *testing.F) {
	f.Add(`{}`)
	f.Add(`{"max_key_lifetime_days":30}`)
	f.Add(`null`)
	f.Add(`[]`)
	f.Add(`"just a string"`)
	f.Add(strings.Repeat(`{"a":`, 100) + `1` + strings.Repeat(`}`, 100))

	f.Fuzz(func(t *testing.T, settings string) {
		ms := &APIStoreMock{
			GetProjectFunc: func(_ context.Context, tenant store.ProjectScope) (*domain.Project, error) {
				id := tenant.ProjectID()
				return &domain.Project{ID: id, OrgID: "org-1", Name: "Test"}, nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v2/settings/general", settings))
		require.NotEqual(t, 0, w.Code)

		// Must not panic. Any HTTP status is acceptable.
	})
}
