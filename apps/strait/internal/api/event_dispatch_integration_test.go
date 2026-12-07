//go:build integration

package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eventDispatchRequestTx runs handleDispatchEvent inside the request transaction
// the router opens for a project-scoped API key.
func eventDispatchRequestTx(t *testing.T, srv *Server, body DispatchEventRequest) (map[string]any, error) {
	t.Helper()
	var out *DispatchEventOutput
	var handlerErr error
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		out, handlerErr = srv.handleDispatchEvent(r.Context(), &DispatchEventInput{Body: body})
		status := http.StatusOK
		if handlerErr != nil {
			status = http.StatusInternalServerError
			var statusErr huma.StatusError
			if errors.As(handlerErr, &statusErr) {
				status = statusErr.GetStatus()
			}
		}
		w.WriteHeader(status)
	}))

	req := httptest.NewRequest(http.MethodPost, "/v1/events/dispatch", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, body.ProjectID)
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:event-dispatch-test")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.ScopeJobsTrigger, domain.ScopeWorkflowsTrigger})
	handler.ServeHTTP(httptest.NewRecorder(), req.WithContext(ctx))
	if handlerErr != nil {
		return nil, handlerErr
	}
	return out.Body, nil
}

func TestEventDispatchStored(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(db.Pool)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: db.Pool,
	})
	t.Cleanup(srv.Close)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-event-dispatch", Name: "event dispatch"}))
	ready := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	paused := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	require.NoError(t, st.PauseJob(ctx, paused.ID, "test"))

	source := &domain.EventSource{ProjectID: projectID, Name: "deploys", Enabled: true}
	require.NoError(t, st.CreateEventSource(ctx, source))
	for _, jobID := range []string{ready.ID, paused.ID} {
		require.NoError(t, st.CreateEventSubscription(ctx, &domain.EventSubscription{
			SourceID: source.ID, TargetType: "job", TargetID: jobID, Enabled: true,
		}))
	}

	count := func(t *testing.T, query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, db.Pool.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}
	request := func(dedupeKey string) DispatchEventRequest {
		return DispatchEventRequest{Source: "deploys", ProjectID: projectID, Payload: []byte(`{"v":1}`), DedupeKey: dedupeKey}
	}

	t.Run("TRIG-067 TRIG-086 concurrent deliveries of one key store one event and start one run", func(t *testing.T) {
		var wg conc.WaitGroup
		errs := make([]error, 8)
		for i := range errs {
			wg.Go(func() {
				_, errs[i] = eventDispatchRequestTx(t, srv, request("concurrent"))
			})
		}
		wg.Wait()
		// A delivery that arrives while another holds the key is told to retry.
		for _, err := range errs {
			if err == nil {
				continue
			}
			var statusErr huma.StatusError
			require.ErrorAs(t, err, &statusErr)
			require.Equal(t, http.StatusConflict, statusErr.GetStatus())
		}
		body, err := eventDispatchRequestTx(t, srv, request("concurrent"))
		require.NoError(t, err)
		assert.Equal(t, true, body["duplicate"])

		assert.Equal(t, 1, count(t, `SELECT count(*) FROM events WHERE project_id = $1 AND dedupe_key = 'concurrent'`, projectID))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, ready.ID))
	})

	t.Run("TRIG-085 TRIG-081 a rejected target is stored with its reason and announced once", func(t *testing.T) {
		before := count(t, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND topic = 'trigger.rejected'`, projectID)

		body, err := eventDispatchRequestTx(t, srv, request("paused-target"))
		require.NoError(t, err)
		eventID, ok := body["event_id"].(string)
		require.True(t, ok)
		_, err = eventDispatchRequestTx(t, srv, request("paused-target"))
		require.NoError(t, err)

		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)
		stored, err := st.GetInboundEvent(ctx, scope, eventID)
		require.NoError(t, err)
		reasons := map[string]string{}
		for _, outcome := range stored.Outcomes {
			reasons[outcome.TargetID] = outcome.Reason
		}
		assert.Equal(t, map[string]string{ready.ID: "", paused.ID: "job_paused"}, reasons)
		assert.Equal(t, before+1,
			count(t, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND topic = 'trigger.rejected'`, projectID))
		assert.Zero(t, count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, paused.ID))
	})
}
