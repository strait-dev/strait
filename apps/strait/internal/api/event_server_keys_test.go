package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// EVT-355. The founder's decision of 2026-12-15: an event key that starts with spawn-await: is
// written by the server only. An event on one would end the wait of a run for its
// child before the child ended, so every route a caller names a key on refuses it.
func TestServerEventKeys_EVT355(t *testing.T) {
	t.Parallel()
	const project = "0190d6c4-0000-7000-8000-000000000001"
	serverKey := domain.SpawnAwaitEventKeyPrefix + "0190d6c4-0000-7000-8000-0000000000aa"

	// newServer counts the events the store is asked to send. Every other call
	// of the store panics, so a refusal is proven to come before any of them.
	newServer := func(t *testing.T) (*Server, *int) {
		t.Helper()
		sent := 0
		mock := &APIStoreMock{
			SendKeyEventFunc: func(context.Context, store.ProjectScope, *domain.KeyEvent) error {
				sent++
				return nil
			},
			SendPrefixEventsFunc: func(context.Context, store.ProjectScope, string, string, *domain.KeyEvent) (store.PrefixSend, error) {
				sent++
				return store.PrefixSend{Sent: 1}, nil
			},
		}
		return newTestServer(t, mock, nil, nil), &sent
	}
	refused := func(t *testing.T, w *httptest.ResponseRecorder) {
		t.Helper()
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), serverEventKeyReason)
	}

	t.Run("EVT-355 send refuses a key of the server and takes any other", func(t *testing.T) {
		t.Parallel()
		srv, sent := newServer(t)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/events/"+serverKey+"/send", `{"payload":{}}`, project))
		refused(t, w)
		assert.Zero(t, *sent)

		w = httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/events/spawn-awaits/send", `{"payload":{}}`, project))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, 1, *sent)
	})

	t.Run("EVT-355 send by prefix refuses a prefix in the keys of the server", func(t *testing.T) {
		t.Parallel()
		srv, sent := newServer(t)
		for _, prefix := range []string{domain.SpawnAwaitEventKeyPrefix, serverKey} {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/events/prefix/"+prefix+"/send", `{"payload":{}}`, project))
			refused(t, w)
		}
		assert.Zero(t, *sent)

		// A shorter prefix is taken; the store leaves the keys of the server out of it.
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/events/prefix/spawn/send", `{"payload":{}}`, project))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, 1, *sent)
	})

	t.Run("EVT-355 dispatch refuses an event_key of the server before it reads the source", func(t *testing.T) {
		t.Parallel()
		srv, sent := newServer(t)
		body, err := json.Marshal(map[string]any{"source": "my-source", "project_id": project, "payload": map[string]any{}, "event_key": serverKey})
		require.NoError(t, err)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/events/dispatch", string(body)))
		refused(t, w)
		assert.Zero(t, *sent)
	})

	t.Run("EVT-355 an SDK wait refuses a key of the server", func(t *testing.T) {
		t.Parallel()
		srv, _ := newServer(t)
		_, err := srv.handleSDKWaitForEvent(t.Context(), &SDKWaitForEventInput{
			RunID: "0190d6c4-0000-7000-8000-0000000000bb",
			Body:  SDKWaitForEventRequest{EventKey: serverKey},
		})
		var status huma.StatusError
		require.ErrorAs(t, err, &status)
		assert.Equal(t, http.StatusBadRequest, status.GetStatus())
		assert.Contains(t, err.Error(), serverEventKeyReason)
	})

	t.Run("EVT-355 a pipeline step may neither wait on nor emit a key of the server", func(t *testing.T) {
		t.Parallel()
		srv, _ := newServer(t)
		err := srv.validatePipelineStepFields(t.Context(), pipelineStepRequest{
			StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: serverKey,
		}, map[string]bool{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), serverEventKeyReason)

		err = srv.validatePipelineStepFields(t.Context(), pipelineStepRequest{
			StepRef: "emit", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "order-1", EventEmitKey: serverKey + "{{.id}}",
		}, map[string]bool{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), serverEventKeyReason)

		require.NoError(t, srv.validatePipelineStepFields(t.Context(), pipelineStepRequest{
			StepRef: "ok", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "order-1", EventEmitKey: "order-done",
		}, map[string]bool{}))
	})

	t.Run("EVT-355 the pipeline create route refuses a step on a key of the server before it stores anything", func(t *testing.T) {
		t.Parallel()
		srv, _ := newServer(t)
		for _, step := range []map[string]any{
			{"step_ref": "wait", "step_type": domain.PipelineStepTypeWaitForEvent, "event_key": serverKey},
			{"step_ref": "emit", "step_type": domain.PipelineStepTypeWaitForEvent, "event_key": "order-1", "event_emit_key": serverKey},
		} {
			body, err := json.Marshal(map[string]any{
				"project_id": project, "name": "Server keys", "slug": "server-keys", "steps": []map[string]any{step},
			})
			require.NoError(t, err)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipelines", string(body), project))
			refused(t, w)
		}
	})
}
