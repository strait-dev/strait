package rest

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil"
)

// What the streams read from Redis holds UUIDs, and what they send holds public ids. A value of the customer is sent as
// it is.
func TestREST029_AStreamSendsPublicIDs(t *testing.T) {
	t.Parallel()

	trigger := &domain.EventTrigger{
		ID: testutil.ID("stream-wait"), ProjectID: testutil.ID("stream-project"), EnvironmentID: testutil.ID("stream-environment"),
		EventKey: testutil.ID("a key of the customer"), Status: domain.EventTriggerStatusReceived,
	}
	update, err := json.Marshal(map[string]any{
		"id": trigger.ID, "event_key": trigger.EventKey, "status": trigger.Status,
		"project_id": trigger.ProjectID, "environment_id": trigger.EnvironmentID,
	})
	require.NoError(t, err)

	t.Run("REST-029 the update of a wait", func(t *testing.T) {
		t.Parallel()
		_, allowed := eventTriggerStreamEnvelopeAllowed(t.Context(), trigger, update)
		require.True(t, allowed, "the project is checked with the UUIDs")
		var sent map[string]string
		require.NoError(t, json.Unmarshal(publicTriggerUpdate(update, trigger), &sent))
		assert.Equal(t, map[string]string{
			"id": publicid.Encode(domain.IDPrefixRunWait, trigger.ID), "event_key": trigger.EventKey, "status": trigger.Status,
			"project_id":     publicid.Encode(domain.IDPrefixProject, trigger.ProjectID),
			"environment_id": publicid.Encode(domain.IDPrefixEnvironment, trigger.EnvironmentID),
		}, sent)
	})
	t.Run("REST-029 the status of a run", func(t *testing.T) {
		t.Parallel()
		out := httptest.NewRecorder()
		feed := runStreamFeed{
			projectID: trigger.ProjectID, runProjectOnly: true, prefix: sseDataFramePrefix(""),
			response: sseResponse{w: out, control: http.NewResponseController(out)},
		}
		message := `{"type":"status_change","run_id":"` + testutil.ID("stream-run") + `","project_id":"` + trigger.ProjectID + `"}`
		require.True(t, feed.forward([]byte(message)))
		assert.Contains(t, out.Body.String(), publicid.Encode(domain.IDPrefixRun, testutil.ID("stream-run")))
		assert.Empty(t, publicidtest.Bare(bytes.TrimPrefix(bytes.TrimSpace(out.Body.Bytes()), []byte("data: "))))
	})
}
