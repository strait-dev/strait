//go:build integration

package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// eventDispatchRequestTx runs handleSendEvents inside the request transaction
// the router opens for a project-scoped API key.
func eventDispatchRequestTx(t *testing.T, srv *Server, body SendEventsRequest) (dispatchAnswer, error) {
	t.Helper()
	var out *SendEventsOutput
	var handlerErr error
	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		out, handlerErr = srv.handleSendEvents(r.Context(), &SendEventsInput{Body: body})
		if handlerErr != nil {
			writeTypedError(w, r, handlerErr)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/events", nil)
	ctx := context.WithValue(req.Context(), ctxProjectIDKey, body.ProjectID)
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:event-dispatch-test")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionEventsSend})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req.WithContext(ctx))
	if rec.Code == http.StatusTooManyRequests {
		// The request got no connection in time. The router drops what the handler
		// made of that and tells the caller to retry, so only its answer counts.
		return dispatchAnswer{}, huma.NewError(rec.Code, rec.Body.String())
	}
	if handlerErr != nil {
		// The status that decides whether the request transaction commits is
		// the one the response writer sent.
		var statusErr huma.StatusError
		require.ErrorAs(t, handlerErr, &statusErr)
		require.Equal(t, statusErr.GetStatus(), rec.Code, rec.Body.String())
	}
	if failed, ok := errors.AsType[*rawStatusError](handlerErr); ok {
		response, ok := failed.body.(SendEventsResponse)
		require.True(t, ok)
		return dispatchAnswerOf(response), handlerErr
	}
	if handlerErr != nil {
		return dispatchAnswer{}, handlerErr
	}
	if out == nil {
		// The request got no transaction in time, so the handler never ran.
		return dispatchAnswer{}, huma.NewError(rec.Code, rec.Body.String())
	}
	return dispatchAnswerOf(out.Body), nil
}

// dispatchAnswer is what an event of a source did, with its zero values in place of the fields that are left out.
type dispatchAnswer struct {
	EventID    string
	Dispatched int
	Duplicate  bool
	Results    []EventOutcome
}

func dispatchAnswerOf(r SendEventsResponse) dispatchAnswer {
	return dispatchAnswer{
		EventID: r.EventID, Dispatched: lo.FromPtr(r.Dispatched), Duplicate: lo.FromPtr(r.Duplicate), Results: lo.FromPtr(r.Results),
	}
}

func TestEventDispatchStored(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	st := store.NewWithContextRouting(appRoleScopedPool(t, db))
	txCfg := appRolePoolConfig(t, db)
	txCfg.MaxConns = 10
	txConns, err := pgxpool.NewWithConfig(ctx, txCfg)
	require.NoError(t, err)
	t.Cleanup(txConns.Close)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: platformDefaultPool{store.NewScopedPool(txConns, txConns, false)},
	})
	closeOnCleanup(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-event-dispatch", Name: "event dispatch"}))
	ready := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	paused := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	require.NoError(t, st.PauseJob(ctx, testutil.AccessProjectScope(paused.ProjectID), paused.ID, "test"))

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
	request := func(dedupeKey string) SendEventsRequest {
		return SendEventsRequest{Source: "deploys", ProjectID: projectID, Payload: []byte(`{"v":1}`), DedupeKey: dedupeKey}
	}

	t.Run("TRIG-067 TRIG-086 concurrent deliveries of one key store one event and start one run", func(t *testing.T) {
		wg := tasks.New(t)
		errs := make([]error, 8)
		for i := range errs {
			wg.Go(func() {
				_, errs[i] = eventDispatchRequestTx(t, srv, request("concurrent"))
			})
		}
		wg.Wait()
		// A delivery that arrives while another holds the key is told to retry, and so is one that
		// waits too long for a connection.
		for _, err := range errs {
			if err == nil {
				continue
			}
			var statusErr huma.StatusError
			require.ErrorAs(t, err, &statusErr)
			require.Contains(t, []int{http.StatusConflict, http.StatusTooManyRequests}, statusErr.GetStatus(), err)
		}
		body, err := eventDispatchRequestTx(t, srv, request("concurrent"))
		require.NoError(t, err)
		assert.True(t, body.Duplicate)

		assert.Equal(t, 1, count(t, `SELECT count(*) FROM events WHERE project_id = $1 AND dedupe_key = 'concurrent'`, projectID))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, ready.ID))
	})

	t.Run("TRIG-067 a delivery that gets no connection is told to retry and stores nothing", func(t *testing.T) {
		held := make([]*pgxpool.Conn, 0, txCfg.MaxConns)
		release := func() {
			for _, conn := range held {
				conn.Release()
			}
			held = nil
		}
		defer release()
		for range txCfg.MaxConns {
			conn, err := txConns.Acquire(ctx)
			require.NoError(t, err)
			held = append(held, conn)
		}

		_, err := eventDispatchRequestTx(t, srv, request("no-connection"))

		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		assert.Equal(t, http.StatusTooManyRequests, statusErr.GetStatus())
		assert.Zero(t, count(t, `SELECT count(*) FROM events WHERE project_id = $1 AND dedupe_key = 'no-connection'`, projectID))

		release()
		body, err := eventDispatchRequestTx(t, srv, request("no-connection"))
		require.NoError(t, err)
		assert.False(t, body.Duplicate, "the refused delivery left nothing behind")
	})

	t.Run("TRIG-085 TRIG-081 a rejected target is stored with its reason and announced once", func(t *testing.T) {
		before := count(t, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND topic = 'trigger.rejected'`, projectID)

		body, err := eventDispatchRequestTx(t, srv, request("paused-target"))
		require.NoError(t, err)
		eventID := body.EventID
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

	t.Run("TRIG-085 a 503 for a failed target keeps the run another target started", func(t *testing.T) {
		healthy := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
		broken := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
		releases := &domain.EventSource{ProjectID: projectID, Name: "releases", Enabled: true}
		require.NoError(t, st.CreateEventSource(ctx, releases))
		for _, jobID := range []string{healthy.ID, broken.ID} {
			require.NoError(t, st.CreateEventSubscription(ctx, &domain.EventSubscription{
				SourceID: releases.ID, TargetType: "job", TargetID: jobID, Enabled: true,
			}))
		}
		// The second target's run cannot be inserted until the trigger is dropped.
		_, err := db.Pool.Exec(ctx, fmt.Sprintf(`
			CREATE FUNCTION event_dispatch_refuse_run() RETURNS trigger LANGUAGE plpgsql
			AS 'BEGIN RAISE EXCEPTION ''no room''; END';
			CREATE TRIGGER event_dispatch_refuse_run BEFORE INSERT ON runs FOR EACH ROW
			WHEN (NEW.definition_id = '%s'::uuid) EXECUTE FUNCTION event_dispatch_refuse_run()`, broken.ID))
		require.NoError(t, err)
		drop := func() {
			_, dropErr := db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS event_dispatch_refuse_run() CASCADE`)
			require.NoError(t, dropErr)
		}
		t.Cleanup(drop)
		delivery := SendEventsRequest{Source: "releases", ProjectID: projectID, Payload: []byte(`{"v":1}`), DedupeKey: "release-1"}

		first, err := eventDispatchRequestTx(t, srv, delivery)

		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		require.Equal(t, http.StatusServiceUnavailable, statusErr.GetStatus())
		assert.Equal(t, 1, first.Dispatched)
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, healthy.ID))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM events WHERE id = $1`, first.EventID))

		drop()
		second, err := eventDispatchRequestTx(t, srv, delivery)

		require.NoError(t, err)
		assert.Equal(t, first.EventID, second.EventID)
		assert.Equal(t, 1, second.Dispatched, "only the failed target starts")
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, healthy.ID))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, broken.ID))
	})
}
