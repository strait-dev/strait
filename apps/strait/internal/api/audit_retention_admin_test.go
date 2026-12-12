package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// newTestServerWithRetentionConfig wires a Server with a non-zero
// AuditRetentionDefaultDays so tests can assert the inherited-default
// path without having to reach into a package-level constant.
func newTestServerWithRetentionConfig(t *testing.T, s APIStore, defaultDays int) *Server {
	t.Helper()
	cfg := &config.Config{
		InternalSecret:            "test-secret-value",
		MaxBulkTriggerItems:       500,
		JWTSigningKey:             testJWTSigningKey,
		AuditRetentionDefaultDays: defaultDays,
	}
	srv := NewServer(ServerDeps{
		Config: cfg,
		Store:  s,
	})
	closeOnCleanup(t, srv)
	return srv
}

// settingsWithRetention stubs the settings read of a project.
func settingsWithRetention(retention domain.RecordRetention) func(context.Context, store.ProjectScope) (domain.ProjectSettings, error) {
	return func(_ context.Context, scope store.ProjectScope) (domain.ProjectSettings, error) {
		settings := domain.DefaultProjectSettings(scope.ProjectID())
		settings.RetentionRecordDays = retention.Days
		settings.RetentionRecordForever = retention.Forever
		return settings, nil
	}
}

func TestGetAuditRetention_ReportsTheDaysTheJobApplies(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		setting       domain.RecordRetention
		defaultDays   int
		wantDays      int
		wantInherited bool
	}{
		{name: "setting at the default", setting: domain.RecordRetention{Days: 365}, defaultDays: 365, wantDays: 365, wantInherited: true},
		{name: "longer setting", setting: domain.RecordRetention{Days: 400}, defaultDays: 365, wantDays: 400},
		{name: "longer default", setting: domain.RecordRetention{Days: 365}, defaultDays: 730, wantDays: 730, wantInherited: true},
		{name: "keep forever", setting: domain.RecordRetention{Days: 400, Forever: true}, defaultDays: 365, wantDays: 0},
		{name: "job off", setting: domain.RecordRetention{Days: 400}, defaultDays: 0, wantDays: 0, wantInherited: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{GetProjectSettingsFunc: settingsWithRetention(tt.setting)}
			srv := newTestServerWithRetentionConfig(t, ms, tt.defaultDays)

			out, err := srv.handleGetAuditRetention(adminCtx("proj-a"), &GetAuditRetentionInput{ID: "proj-a"})
			require.NoError(t, err)
			assert.Equal(t, GetAuditRetentionResponse{
				ProjectID: "proj-a", Days: tt.wantDays, InheritedFromDefault: tt.wantInherited,
			}, out.Body)
		})
	}
}

func TestGetAuditRetention_RequiresAdmin(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	_, err := srv.handleGetAuditRetention(nonAdminCtx("proj-a"), &GetAuditRetentionInput{ID: "proj-a"})
	require.Error(t, err)
	assert.Contains(t,
		err.Error(), "admin")
}

func TestGetAuditRetention_RejectsCrossTenant(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	_, err := srv.handleGetAuditRetention(adminCtx("proj-a"), &GetAuditRetentionInput{ID: "proj-b"})
	require.Error(t, err)
	assert.Contains(t,
		err.Error(), "not found")
}

func TestPutAuditRetention_PersistsAndEmitsAudit(t *testing.T) {
	t.Parallel()

	var (
		mu           sync.Mutex
		stored       domain.ProjectSettingsPatch
		storedScope  string
		selfAuditHit bool
		seenOldDays  float64
		seenNewDays  float64
	)

	ms := &APIStoreMock{
		GetProjectSettingsFunc: settingsWithRetention(domain.RecordRetention{Days: 500}),
		UpdateProjectSettingsFunc: func(_ context.Context, scope store.ProjectScope, patch domain.ProjectSettingsPatch) error {
			mu.Lock()
			defer mu.Unlock()
			storedScope = scope.ProjectID()
			stored = patch
			return nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
			mu.Lock()
			defer mu.Unlock()
			if ev.Action == domain.AuditActionRetentionUpdated {
				selfAuditHit = true
				var d map[string]any
				_ = json.Unmarshal(ev.Details, &d)
				if v, ok := d["old_days"].(float64); ok {
					seenOldDays = v
				}
				if v, ok := d["new_days"].(float64); ok {
					seenNewDays = v
				}
			}
			return nil
		}),
	}
	srv := newTestServerWithRetentionConfig(t, ms, 365)

	in := &UpdateAuditRetentionInput{ID: "proj-a"}
	in.Body.Days = 400
	out, err := srv.handleSetAuditRetention(adminCtx("proj-a"), in)
	require.NoError(t, err)
	assert.Equal(t, UpdateAuditRetentionResponse{ProjectID: "proj-a", Days: 400}, out.Body)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, "proj-a", storedScope)
	assert.Equal(t, auditRetentionPatch(400), stored)
	require.True(t, selfAuditHit)
	assert.InDelta(t, 500, seenOldDays, 1e-9)
	assert.InDelta(t, 400, seenNewDays, 1e-9)
}

func TestPutAuditRetention_RejectsNegative(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		UpdateProjectSettingsFunc: func(context.Context, store.ProjectScope, domain.ProjectSettingsPatch) error {
			assert.Fail(t, "an invalid input must not be written")
			return nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	in := &UpdateAuditRetentionInput{ID: "proj-a"}
	in.Body.Days = -1
	_, err := srv.handleSetAuditRetention(adminCtx("proj-a"), in)
	require.Error(t, err)
	assert.Contains(t,
		err.Error(), "keep forever")
}

// REC-085: a retention shorter than one year is refused; zero keeps every entry.
func TestPutAuditRetention_RejectsBelowFloor(t *testing.T) {
	t.Parallel()
	for _, days := range []int{1, 30, 364} {
		t.Run(fmt.Sprintf("REC-085 %d days", days), func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{
				UpdateProjectSettingsFunc: func(context.Context, store.ProjectScope, domain.ProjectSettingsPatch) error {
					assert.Fail(t, "a retention below the floor must not be written")
					return nil
				},
			}
			srv := newTestServer(t, ms, nil, nil)

			in := &UpdateAuditRetentionInput{ID: "proj-a"}
			in.Body.Days = days
			_, err := srv.handleSetAuditRetention(adminCtx("proj-a"), in)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "between 365")
		})
	}
}

func TestPutAuditRetention_RejectsOverflowDays(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		UpdateProjectSettingsFunc: func(context.Context, store.ProjectScope, domain.ProjectSettingsPatch) error {
			assert.Fail(t, "a retention over the maximum must not be written")
			return nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	in := &UpdateAuditRetentionInput{ID: "proj-a"}
	in.Body.Days = domain.MaxAuditRetentionDays + 1
	_, err := srv.handleSetAuditRetention(adminCtx("proj-a"), in)
	require.Error(t, err)
	assert.Contains(t,
		err.Error(), "36500")
}

func TestPutAuditRetention_AuditFailureFailsRequest(t *testing.T) {
	t.Parallel()

	var setCalls atomic.Int64
	ms := &APIStoreMock{
		UpdateProjectSettingsFunc: func(context.Context, store.ProjectScope, domain.ProjectSettingsPatch) error {
			setCalls.Add(1)
			return nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
			require.Equal(t, domain.AuditActionRetentionUpdated,

				ev.Action,
			)

			return errors.New("audit unavailable")
		}),
	}
	srv := newTestServerWithRetentionConfig(t, ms, 365)

	in := &UpdateAuditRetentionInput{ID: "proj-a"}
	in.Body.Days = 400
	_, err := srv.handleSetAuditRetention(adminCtx("proj-a"), in)
	require.True(
		t, isHumaStatusError(err, 500))
	require.EqualValues(t, 1, setCalls.Load())
}

func TestPutAuditRetention_ZeroKeepsEveryEntry(t *testing.T) {
	t.Parallel()

	var stored domain.ProjectSettingsPatch
	ms := &APIStoreMock{
		UpdateProjectSettingsFunc: func(_ context.Context, _ store.ProjectScope, patch domain.ProjectSettingsPatch) error {
			stored = patch
			return nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(context.Context, *domain.AuditEvent) error { return nil }),
	}
	srv := newTestServerWithRetentionConfig(t, ms, 365)

	in := &UpdateAuditRetentionInput{ID: "proj-a"}
	_, err := srv.handleSetAuditRetention(adminCtx("proj-a"), in)
	require.NoError(t, err)

	require.NotNil(t, stored.RetentionRecordForever)
	assert.True(t, *stored.RetentionRecordForever)
	assert.Nil(t, stored.RetentionRecordDays)
}

func TestPutAuditRetention_RefusesASuspendedProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetProjectStateFunc: func(context.Context, store.ProjectScope) (store.ProjectState, error) {
			return store.ProjectState{Suspended: true}, nil
		},
		UpdateProjectSettingsFunc: func(context.Context, store.ProjectScope, domain.ProjectSettingsPatch) error {
			assert.Fail(t, "a suspended project must not be written")
			return nil
		},
	}
	srv := newTestServerWithRetentionConfig(t, ms, 365)

	in := &UpdateAuditRetentionInput{ID: "proj-a"}
	in.Body.Days = 400
	_, err := srv.handleSetAuditRetention(adminCtx("proj-a"), in)
	require.True(t, isHumaStatusError(err, 403), "got %v", err)
}

func TestPutAuditRetention_RequiresAdmin(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	in := &UpdateAuditRetentionInput{ID: "proj-a"}
	in.Body.Days = 400
	_, err := srv.handleSetAuditRetention(nonAdminCtx("proj-a"), in)
	require.Error(t, err)
	assert.Contains(t,
		err.Error(), "admin")
}

func TestPutAuditRetention_RejectsCrossTenant(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	in := &UpdateAuditRetentionInput{ID: "proj-b"}
	in.Body.Days = 400
	_, err := srv.handleSetAuditRetention(adminCtx("proj-a"), in)
	require.Error(t, err)
	assert.Contains(t,
		err.Error(), "not found")
}

// PROJ-019: the audit retention endpoint writes the same setting as the project
// settings, so it keeps the configured limit.
func TestPutAuditRetention_KeepsTheConfiguredLimit(t *testing.T) {
	t.Parallel()
	for _, days := range []int{0, 401} {
		t.Run(fmt.Sprintf("PROJ-019 %d days", days), func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{
				UpdateProjectSettingsFunc: func(context.Context, store.ProjectScope, domain.ProjectSettingsPatch) error {
					assert.Fail(t, "a retention over the limit must not be written")
					return nil
				},
			}
			srv := NewServer(ServerDeps{
				Config:         &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
				Store:          ms,
				RetentionLimit: fixedRetention{runs: 30, record: 400},
			})
			closeOnCleanup(t, srv)

			in := &UpdateAuditRetentionInput{ID: "proj-a"}
			in.Body.Days = days
			_, err := srv.handleSetAuditRetention(adminCtx("proj-a"), in)
			require.True(t, isHumaStatusError(err, 400), "got %v", err)
		})
	}
}
