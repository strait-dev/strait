package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The exact limits of a start time, on a clock that stands still. The route is in
// TestTriggerScheduledAtBoundaries_RUNS053.
func TestValidateTriggerScheduledAt_ExactLimits_RUNS053(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const month = 30 * 24 * time.Hour
		for after, says := range map[time.Duration]string{
			-time.Nanosecond:    "past",
			0:                   "",
			month:               "",
			month + time.Second: "30 days",
		} {
			err := validateTriggerScheduledAt(new(time.Now().Add(after)))
			if says == "" {
				require.NoError(t, err, after)
				continue
			}
			assert.ErrorContains(t, err, says, after)
		}
	})
}

// Only a running run can pause. A refused pause names the state and moves nothing.
func TestHandlePauseRun_OtherStatesAreRefused_RUNS163(t *testing.T) {
	t.Parallel()
	for _, state := range []domain.RunStateName{
		domain.RunStateQueued, domain.RunStateScheduled, domain.RunStateWaiting,
		domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateCanceled, domain.RunStateDeadLetter,
	} {
		t.Run(string(state), func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: state, ExecutionMode: domain.ExecutionModeHTTP}, nil
				},
				UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
					assert.Fail(t, "a refused pause moved the run")
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, "/v1/runs/run-1/pause", "", "proj-1"))
			require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), ErrorCodeInvalidRunState)
			assert.Contains(t, rec.Body.String(), string(state))
		})
	}
}

// A request body holds an event of up to 1 MiB by default. One byte more is refused before anything is read.
func TestEventDispatch_BodyLimit_TRIG062(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventSourceByNameFunc: func(_ context.Context, projectID, name string) (*domain.EventSource, error) {
			return &domain.EventSource{ID: "src-1", ProjectID: projectID, Name: name, Enabled: true}, nil
		},
		ListEventSubscriptionsBySourceFunc: func(context.Context, store.TenantScope, string) ([]domain.EventSubscription, error) {
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	const head, tail = `{"source":"s","project_id":"proj-1","payload":"`, `"}`
	for size, want := range map[int]int{1 << 20: http.StatusOK, 1<<20 + 1: http.StatusRequestEntityTooLarge} {
		body := head + strings.Repeat("x", size-len(head)-len(tail)) + tail
		require.Len(t, body, size)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedRequest(http.MethodPost, "/v1/events/dispatch", body))
		assert.Equal(t, want, rec.Code, "%d bytes: %s", size, rec.Body.String())
	}
}

// The schema of a source describes its events and is not checked: an event that breaks it still starts its run.
func TestEventDispatch_SourceSchemaIsNotChecked_TRIG063(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventSourceByNameFunc: func(_ context.Context, projectID, name string) (*domain.EventSource, error) {
			return &domain.EventSource{
				ID: "src-1", ProjectID: projectID, Name: name, Enabled: true,
				Schema: []byte(`{"type":"object","required":["order"]}`),
			}, nil
		},
		ListEventSubscriptionsBySourceFunc: func(context.Context, store.TenantScope, string) ([]domain.EventSubscription, error) {
			return []domain.EventSubscription{{ID: "sub-1", SourceID: "src-1", TargetType: "job", TargetID: "job-1", Enabled: true}}, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, Enabled: true, Version: 1, VersionID: "jv-1", ProjectID: "proj-1"}, nil
		},
	}
	started := 0
	srv := newTestServer(t, ms, &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		started++
		run.ID = "run-1"
		return nil
	}}, nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, authedRequest(http.MethodPost, "/v1/events/dispatch", `{"source":"s","project_id":"proj-1","payload":{"other":1}}`))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, 1, started)
}
