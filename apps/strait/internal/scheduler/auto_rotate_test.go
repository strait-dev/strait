package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type mockAutoRotateStore struct {
	mockReaperStore

	listDueRotationFn  func(ctx context.Context) ([]domain.APIKey, error)
	createAPIKeyFn     func(ctx context.Context, key *domain.APIKey) error
	createRotatedFn    func(ctx context.Context, oldKeyID string, newKey *domain.APIKey, graceExpiresAt time.Time) error
	getProjectQuotaFn  func(ctx context.Context, projectID string) (*store.ProjectQuota, error)
	markRotatedFn      func(ctx context.Context, oldKeyID, newKeyID string, graceExpiresAt time.Time) error
	revokeAPIKeyFn     func(ctx context.Context, id string) error
	disableRotationFn  func(ctx context.Context, id string) error
	createAuditEventFn func(ctx context.Context, ev *domain.AuditEvent) error
}

var _ AutoRotateAPIKeysStore = (*mockAutoRotateStore)(nil)

func (m *mockAutoRotateStore) ListAPIKeysDueRotation(ctx context.Context) ([]domain.APIKey, error) {
	if m.listDueRotationFn != nil {
		return m.listDueRotationFn(ctx)
	}
	return nil, nil
}

func (m *mockAutoRotateStore) CreateAPIKey(ctx context.Context, key *domain.APIKey) error {
	if m.createAPIKeyFn != nil {
		return m.createAPIKeyFn(ctx, key)
	}
	return nil
}

func (m *mockAutoRotateStore) CreateRotatedAPIKey(ctx context.Context, oldKeyID string, newKey *domain.APIKey, graceExpiresAt time.Time) error {
	if m.createRotatedFn != nil {
		return m.createRotatedFn(ctx, oldKeyID, newKey, graceExpiresAt)
	}
	if err := m.CreateAPIKey(ctx, newKey); err != nil {
		return err
	}
	return m.MarkAPIKeyRotated(ctx, oldKeyID, newKey.ID, graceExpiresAt)
}

func (m *mockAutoRotateStore) GetProjectQuota(ctx context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
	projectID := scope.ProjectID()
	if m.getProjectQuotaFn != nil {
		return m.getProjectQuotaFn(ctx, projectID)
	}
	return &store.ProjectQuota{ProjectID: projectID, MaxKeyLifetimeDays: 90}, nil
}

func (m *mockAutoRotateStore) MarkAPIKeyRotated(ctx context.Context, oldKeyID, newKeyID string, graceExpiresAt time.Time) error {
	if m.markRotatedFn != nil {
		return m.markRotatedFn(ctx, oldKeyID, newKeyID, graceExpiresAt)
	}
	return nil
}

func (m *mockAutoRotateStore) RevokeAPIKey(ctx context.Context, _ store.ProjectScope, id string) error {
	if m.revokeAPIKeyFn != nil {
		return m.revokeAPIKeyFn(ctx, id)
	}
	return nil
}

func (m *mockAutoRotateStore) DisableAPIKeyAutoRotation(ctx context.Context, id string) error {
	if m.disableRotationFn != nil {
		return m.disableRotationFn(ctx, id)
	}
	return nil
}

func (m *mockAutoRotateStore) AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error {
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

func TestAutoRotateAPIKeys_RotatesExpiredKey_ACC054(t *testing.T) {
	t.Parallel()

	var createdKey *domain.APIKey
	var markedOldID string
	var markedNewID string
	var auditAction string
	var webhookPayload map[string]any
	webhookServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.NoError(t,
			json.NewDecoder(r.
				Body).Decode(&webhookPayload))

		w.WriteHeader(http.StatusOK)
	}))
	defer webhookServer.Close()

	rotationDays30 := 30
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{
				{
					ID:                    "old-key-1",
					ProjectID:             "proj-1",
					OrgID:                 "org-1",
					Name:                  "My Key",
					Scopes:                []string{"jobs:read", "jobs:write"},
					EnvironmentID:         "env-prod",
					RotationIntervalDays:  &rotationDays30,
					RotationWebhookURL:    webhookServer.URL,
					RotationWebhookSecret: rotationWebhookSecretForTest(),
				},
			}, nil
		},
		createAPIKeyFn: func(_ context.Context, key *domain.APIKey) error {
			createdKey = key
			key.ID = "new-key-1" // simulate DB generating ID
			return nil
		},
		markRotatedFn: func(_ context.Context, oldID, newID string, _ time.Time) error {
			markedOldID = oldID
			markedNewID = newID
			return nil
		},
		createAuditEventFn: func(_ context.Context, ev *domain.AuditEvent) error {
			auditAction = ev.Action
			return nil
		},
	}

	r := newSignedAutoRotateReaper(ms)
	r.rotationWebhookClient = webhookServer.Client()
	r.autoRotateAPIKeys(context.Background())
	require.NotNil(t, createdKey)
	require.Equal(t, "proj-1",
		createdKey.
			ProjectID)
	require.Equal(t, "org-1",
		createdKey.
			OrgID)
	require.Equal(t, "env-prod",
		createdKey.
			EnvironmentID,
	)
	require.Len(t, createdKey.Scopes, 2)
	require.Equal(t, "jobs:read", createdKey.Scopes[0])
	require.NotNil(t, createdKey.
		NextRotationAt,
	)
	require.NotNil(t, createdKey.
		ExpiresAt,
	)
	require.LessOrEqual(t, createdKey.ExpiresAt.Unix(), time.Now().Add(91*24*time.Hour).Unix())
	require.NotEmpty(t, createdKey.KeyPrefix)
	require.Len(t, createdKey.KeyPrefix, 12)
	require.NotEmpty(t,
		createdKey.KeyHash,
	)
	require.Equal(t, "old-key-1",
		markedOldID,
	)
	require.Equal(t, "new-key-1",
		markedNewID,
	)
	require.Equal(t, "api_key.auto_rotated",

		auditAction,
	)
	require.NotEmpty(t,
		webhookPayload["new_key"])
	require.Equal(t, createdKey.
		KeyPrefix,
		webhookPayload["new_key_prefix"])
}

func TestAutoRotateAPIKeys_SkipsKeyWithoutWebhook_ACC056(t *testing.T) {
	t.Parallel()

	var created atomic.Int32
	var disabledID string
	rotationDays := 30
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{{
				ID:                   "old-key-1",
				ProjectID:            "proj-1",
				Name:                 "My Key",
				RotationIntervalDays: &rotationDays,
			}}, nil
		},
		createAPIKeyFn: func(context.Context, *domain.APIKey) error {
			created.Add(1)
			return nil
		},
		disableRotationFn: func(_ context.Context, id string) error {
			disabledID = id
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil).WithAllowPrivateEndpoints(true)
	r.rotationWebhookClient = successfulRotationWebhookClient()
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 0,
		created.Load())
	require.Equal(t, "old-key-1",
		disabledID,
	)
}

func TestAutoRotateAPIKeys_SkipsKeyWithoutSigningSecret(t *testing.T) {
	t.Parallel()

	var created atomic.Int32
	rotationDays := 30
	webhookURL := rotationWebhookURLForTest(t)
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{{
				ID:                   "old-key-1",
				ProjectID:            "proj-1",
				Name:                 "legacy-unsigned",
				RotationIntervalDays: &rotationDays,
				RotationWebhookURL:   webhookURL,
			}}, nil
		},
		createAPIKeyFn: func(context.Context, *domain.APIKey) error {
			created.Add(1)
			return nil
		},
	}

	r := newSignedAutoRotateReaper(ms)
	r.rotationWebhookClient = successfulRotationWebhookClient()
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 0,
		created.Load())
}

func TestAutoRotateAPIKeys_SkipsNoExpiryWhenNoLifetimePolicy(t *testing.T) {
	t.Parallel()

	var created atomic.Int32
	rotationDays := 30
	webhookURL := rotationWebhookURLForTest(t)
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{{
				ID:                    "old-key-1",
				ProjectID:             "proj-1",
				Name:                  "legacy-no-expiry",
				RotationIntervalDays:  &rotationDays,
				RotationWebhookURL:    webhookURL,
				RotationWebhookSecret: rotationWebhookSecretForTest(),
			}}, nil
		},
		getProjectQuotaFn: func(_ context.Context, projectID string) (*store.ProjectQuota, error) {
			return &store.ProjectQuota{ProjectID: projectID, MaxKeyLifetimeDays: 0}, nil
		},
		createAPIKeyFn: func(context.Context, *domain.APIKey) error {
			created.Add(1)
			return nil
		},
	}

	r := newSignedAutoRotateReaper(ms)
	r.rotationWebhookClient = successfulRotationWebhookClient()
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 0,
		created.Load())
}

func TestAutoRotateAPIKeys_SkipsOverlongExpiry(t *testing.T) {
	t.Parallel()

	var created atomic.Int32
	rotationDays := 30
	webhookURL := rotationWebhookURLForTest(t)
	overlong := time.Now().Add(365 * 24 * time.Hour)
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{{
				ID:                    "old-key-1",
				ProjectID:             "proj-1",
				Name:                  "overlong-expiry",
				ExpiresAt:             &overlong,
				RotationIntervalDays:  &rotationDays,
				RotationWebhookURL:    webhookURL,
				RotationWebhookSecret: rotationWebhookSecretForTest(),
			}}, nil
		},
		getProjectQuotaFn: func(_ context.Context, projectID string) (*store.ProjectQuota, error) {
			return &store.ProjectQuota{ProjectID: projectID, MaxKeyLifetimeDays: 30}, nil
		},
		createAPIKeyFn: func(context.Context, *domain.APIKey) error {
			created.Add(1)
			return nil
		},
	}

	r := newSignedAutoRotateReaper(ms)
	r.rotationWebhookClient = successfulRotationWebhookClient()
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 0,
		created.Load())
}

func TestReaperMaintenanceCycleRunsAutoRotate(t *testing.T) {
	t.Parallel()

	var listed atomic.Int32
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			listed.Add(1)
			return nil, nil
		},
	}
	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)

	r.runMaintenanceCycle(context.Background())
	require.EqualValues(t, 1,
		listed.Load())
}

func TestAutoRotateAPIKeys_NoDueKeys(t *testing.T) {
	t.Parallel()
	var created atomic.Int32
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return nil, nil
		},
		createAPIKeyFn: func(context.Context, *domain.APIKey) error {
			created.Add(1)
			return nil
		},
	}

	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 0,
		created.Load())
}

func TestAutoRotateAPIKeys_CreateFails_SkipsKey(t *testing.T) {
	t.Parallel()
	rotationDays7 := 7
	webhookURL := rotationWebhookURLForTest(t)
	var markCalled atomic.Int32
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{
				{ID: "key-1", ProjectID: "proj-1", RotationIntervalDays: &rotationDays7, RotationWebhookURL: webhookURL, RotationWebhookSecret: rotationWebhookSecretForTest()},
			}, nil
		},
		createAPIKeyFn: func(context.Context, *domain.APIKey) error {
			return context.DeadlineExceeded // simulate DB error
		},
		markRotatedFn: func(context.Context, string, string, time.Time) error {
			markCalled.Add(1)
			return nil
		},
	}

	r := newSignedAutoRotateReaper(ms)
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 0,
		markCalled.Load())
}

func TestAutoRotateAPIKeys_MarkRotatedFailsRevokesStandaloneKey(t *testing.T) {
	t.Parallel()

	rotationDays := 30
	webhookURL := rotationWebhookURLForTest(t)
	var created atomic.Int32
	var revokeCalled atomic.Int32
	var auditCalled atomic.Int32
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{{
				ID:                    "old-key-1",
				ProjectID:             "proj-1",
				Name:                  "My Key",
				RotationIntervalDays:  &rotationDays,
				RotationWebhookURL:    webhookURL,
				RotationWebhookSecret: rotationWebhookSecretForTest(),
			}}, nil
		},
		createAPIKeyFn: func(context.Context, *domain.APIKey) error {
			created.Add(1)
			return nil
		},
		markRotatedFn: func(context.Context, string, string, time.Time) error {
			return context.Canceled
		},
		revokeAPIKeyFn: func(_ context.Context, _ string) error {
			revokeCalled.Add(1)
			return nil
		},
		createAuditEventFn: func(context.Context, *domain.AuditEvent) error {
			auditCalled.Add(1)
			return nil
		},
	}

	r := newSignedAutoRotateReaper(ms)
	r.rotationWebhookClient = successfulRotationWebhookClient()
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 1,
		created.Load())
	require.EqualValues(t, 1,
		revokeCalled.Load())
	require.EqualValues(t, 0,
		auditCalled.Load())
}

func TestAutoRotateAPIKeys_MultipleKeys(t *testing.T) {
	t.Parallel()
	days7, days14, days30 := 7, 14, 30
	webhookURL := rotationWebhookURLForTest(t)
	var created atomic.Int32
	var marked atomic.Int32
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{
				{ID: "key-1", ProjectID: "proj-1", RotationIntervalDays: &days7, RotationWebhookURL: webhookURL, RotationWebhookSecret: rotationWebhookSecretForTest()},
				{ID: "key-2", ProjectID: "proj-2", RotationIntervalDays: &days14, RotationWebhookURL: webhookURL, RotationWebhookSecret: rotationWebhookSecretForTest()},
				{ID: "key-3", ProjectID: "proj-1", RotationIntervalDays: &days30, RotationWebhookURL: webhookURL, RotationWebhookSecret: rotationWebhookSecretForTest()},
			}, nil
		},
		createAPIKeyFn: func(_ context.Context, key *domain.APIKey) error {
			key.ID = "new-" + key.ProjectID
			created.Add(1)
			return nil
		},
		markRotatedFn: func(context.Context, string, string, time.Time) error {
			marked.Add(1)
			return nil
		},
		createAuditEventFn: func(context.Context, *domain.AuditEvent) error { return nil },
	}

	r := newSignedAutoRotateReaper(ms)
	r.rotationWebhookClient = successfulRotationWebhookClient()
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 3,
		created.Load())
	require.EqualValues(t, 3,
		marked.Load())
}

func TestAutoRotateAPIKeys_NilRotationDays_NoNextRotation(t *testing.T) {
	t.Parallel()
	var createdKey *domain.APIKey
	webhookURL := rotationWebhookURLForTest(t)
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{
				{ID: "key-1", ProjectID: "proj-1", RotationIntervalDays: nil, RotationWebhookURL: webhookURL, RotationWebhookSecret: rotationWebhookSecretForTest()},
			}, nil
		},
		createAPIKeyFn: func(_ context.Context, key *domain.APIKey) error {
			createdKey = key
			key.ID = "new-key"
			return nil
		},
		markRotatedFn:      func(context.Context, string, string, time.Time) error { return nil },
		createAuditEventFn: func(context.Context, *domain.AuditEvent) error { return nil },
	}

	r := newSignedAutoRotateReaper(ms)
	r.rotationWebhookClient = successfulRotationWebhookClient()
	r.autoRotateAPIKeys(context.Background())
	require.Nil(t, createdKey.NextRotationAt)
}

func rotationWebhookURLForTest(t *testing.T) string {
	t.Helper()
	// A literal, so the guard of newSignedAutoRotateReaper has no name to look up.
	return "https://10.0.0.10/hook"
}

func rotationWebhookSecretForTest() []byte {
	return []byte("ciphertext")
}

func newSignedAutoRotateReaper(s ReaperStore) *Reaper {
	return NewReaper(s, time.Second, 30*time.Second, 0, 0, false, nil).
		WithAllowPrivateEndpoints(true).
		WithRotationSecretDecryptor(stubSecretDecryptor{plaintext: []byte("rotation-secret")})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func successfulRotationWebhookClient() *http.Client {
	return &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       http.NoBody,
			Request:    req,
		}, nil
	})}
}

func TestAutoRotateAPIKeys_StoreNotImplemented_Noop(t *testing.T) {
	t.Parallel()
	// mockReaperStore does NOT implement AutoRotateAPIKeysStore
	ms := &mockReaperStore{}
	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)
	r.autoRotateAPIKeys(context.Background()) // should not panic
}

func TestNotifyRotationWebhook_BlocksPrivateURL(t *testing.T) {
	t.Parallel()

	var called atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	r := NewReaper(&mockReaperStore{}, time.Second, 30*time.Second, 0, 0, false, nil)
	require.Error(t, r.
		notifyRotationWebhook(context.
			Background(), server.
			URL, nil, "old-key",
			"new-key",
			"strait_secret",

			"strait_secre",
			"proj-1"))
	require.EqualValues(t, 0,
		called.Load())
}

func TestNotifyRotationWebhook_BlocksPlaintextEvenWithPrivateEndpoints(t *testing.T) {
	t.Parallel()

	var called atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	r := NewReaper(&mockReaperStore{}, time.Second, 30*time.Second, 0, 0, false, nil).WithAllowPrivateEndpoints(true)
	require.Error(t, r.
		notifyRotationWebhook(context.
			Background(), server.
			URL, nil, "old-key",
			"new-key",
			"strait_secret",

			"strait_secre",
			"proj-1"))
	require.EqualValues(t, 0,
		called.Load())
}

func TestAutoRotateAPIKeys_WebhookFailureRevokesNewKeyKeepsOldActive_ACC055(t *testing.T) {
	t.Parallel()

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	rotationDays := 30
	var marked atomic.Int32
	var created atomic.Int32
	var revoked atomic.Int32
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{{
				ID:                    "old-key-1",
				ProjectID:             "proj-1",
				OrgID:                 "org-1",
				Name:                  "My Key",
				RotationIntervalDays:  &rotationDays,
				RotationWebhookURL:    server.URL,
				RotationWebhookSecret: rotationWebhookSecretForTest(),
			}}, nil
		},
		createAPIKeyFn: func(_ context.Context, key *domain.APIKey) error {
			require.Equal(t, "org-1",
				key.OrgID)

			created.Add(1)
			return nil
		},
		markRotatedFn: func(context.Context, string, string, time.Time) error {
			marked.Add(1)
			return nil
		},
		revokeAPIKeyFn: func(_ context.Context, _ string) error {
			revoked.Add(1)
			return nil
		},
	}

	r := newSignedAutoRotateReaper(ms)
	r.rotationWebhookClient = server.Client()
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 0,
		marked.Load())
	require.EqualValues(t, 1,
		created.Load())
	require.EqualValues(t, 1,
		revoked.Load())
}

func TestAutoRotateAPIKeys_MarksOldKeyOnlyAfterWebhookDelivery(t *testing.T) {
	t.Parallel()

	var delivered atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		delivered.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	rotationDays := 30
	var marked atomic.Int32
	ms := &mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{{
				ID:                    "old-key-1",
				ProjectID:             "proj-1",
				Name:                  "My Key",
				RotationIntervalDays:  &rotationDays,
				RotationWebhookURL:    server.URL,
				RotationWebhookSecret: rotationWebhookSecretForTest(),
			}}, nil
		},
		createAPIKeyFn: func(_ context.Context, key *domain.APIKey) error {
			key.ID = "new-key-1"
			return nil
		},
		markRotatedFn: func(context.Context, string, string, time.Time) error {
			require.EqualValues(t, 1,
				delivered.Load(),
			)

			marked.Add(1)
			return nil
		},
		createAuditEventFn: func(context.Context, *domain.AuditEvent) error { return nil },
	}

	r := newSignedAutoRotateReaper(ms)
	r.rotationWebhookClient = server.Client()
	r.autoRotateAPIKeys(context.Background())
	require.EqualValues(t, 1,
		marked.Load())
}

// A rotation whose audit event is not stored has happened, so it must not pass in silence.
func TestAutoRotateAPIKeys_LogsALostAuditEvent(t *testing.T) {
	t.Parallel()

	webhookServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer webhookServer.Close()
	rotationDays := 30
	logs := &bytes.Buffer{}
	revoked := false
	r := newSignedAutoRotateReaper(&mockAutoRotateStore{
		listDueRotationFn: func(context.Context) ([]domain.APIKey, error) {
			return []domain.APIKey{{
				ID: "old-key-1", ProjectID: "proj-1", Name: "My Key", RotationIntervalDays: &rotationDays,
				RotationWebhookURL: webhookServer.URL, RotationWebhookSecret: rotationWebhookSecretForTest(),
			}}, nil
		},
		createAPIKeyFn: func(_ context.Context, key *domain.APIKey) error {
			key.ID = "new-key-1"
			return nil
		},
		revokeAPIKeyFn:     func(context.Context, string) error { revoked = true; return nil },
		createAuditEventFn: func(context.Context, *domain.AuditEvent) error { return errors.New("the record is away") },
	})
	r.rotationWebhookClient = webhookServer.Client()
	r.logger = slog.New(slog.NewJSONHandler(logs, nil))
	r.autoRotateAPIKeys(t.Context())

	assert.Contains(t, logs.String(), `"level":"ERROR","msg":"failed to write the audit event of an auto-rotated api key","key_id":"old-key-1","new_key_id":"new-key-1","error":"the record is away"`)
	assert.False(t, revoked, "the replacement was delivered and stays valid")
}
