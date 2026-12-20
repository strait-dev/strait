package logdrain

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
)

// REST-029: no line of a log drain of any type holds a bare UUID. Splunk asks for a channel that is a UUID, so that
// one header stays.
func TestDrain_REST029_NoLineCarriesABareUUID(t *testing.T) {
	t.Parallel()
	for drainType, bareHeaders := range map[string][]string{
		"http": nil, domain.LogDrainTypeDatadog: nil, domain.LogDrainTypeSplunk: {splunkChannelHeader},
	} {
		t.Run(drainType, func(t *testing.T) {
			t.Parallel()
			var (
				header http.Header
				body   []byte
			)
			server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				header = r.Header.Clone()
				body, _ = io.ReadAll(r.Body)
			}))
			t.Cleanup(server.Close)
			line := domain.RunEvent{ID: domain.NewIDString(), RunID: domain.NewIDString(), Type: domain.EventLog, Message: "hello", CreatedAt: time.Now()}
			err := newTestService().DrainBatch(t.Context(),
				&domain.LogDrain{ID: domain.NewIDString(), DrainType: drainType, EndpointURL: server.URL},
				[]domain.LogDrainEvent{{Event: line, EventID: domain.NewIDString(), EventSeq: 1, EventVersion: 1}})
			require.NoError(t, err)

			require.NotEmpty(t, body)
			assert.Equal(t, bareHeaders, publicidtest.BareHeaders(header))
			for part := range bytes.Lines(body) {
				assert.Empty(t, publicidtest.Bare(part), "line %s", part)
			}
		})
	}
}

// REST-029: the alert an operator gets about a deleted project names it as the API does, in the text too. The
// organization keeps the id the sign-in service gave it, whatever it looks like.
func TestOperatorWebhook_REST029_CarriesNoBareUUID(t *testing.T) {
	t.Parallel()
	var got json.RawMessage
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&got))
	}))
	t.Cleanup(server.Close)
	organization := domain.NewIDString()
	require.NoError(t, testOperatorWebhook(server, "/hook").ProjectDeleteRequested(t.Context(), domain.ProjectDelete{
		ProjectID: domain.NewIDString(), OrgID: organization, DeletedAt: time.Now(),
	}))
	var alert map[string]string
	require.NoError(t, json.Unmarshal(got, &alert))
	assert.Equal(t, organization, alert["organization_id"])
	delete(alert, "organization_id")
	rest, err := json.Marshal(alert)
	require.NoError(t, err)
	assert.Empty(t, publicidtest.Bare(rest), "alert %s", got)
}
