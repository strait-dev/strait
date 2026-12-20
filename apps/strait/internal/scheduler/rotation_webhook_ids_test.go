package scheduler

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
)

// REST-029: the message of a rotated key names every id with its prefix, in the body and in the headers.
func TestNotifyRotationWebhook_REST029_NoBareUUID(t *testing.T) {
	t.Parallel()
	var body []byte
	var headers http.Header
	server := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, _ = io.ReadAll(r.Body)
		headers = r.Header.Clone()
	}))
	defer server.Close()
	r := NewReaper(&mockReaperStore{}, time.Second, 30*time.Second, 0, 0, false, nil).
		WithAllowPrivateEndpoints(true).
		WithRotationSecretDecryptor(stubSecretDecryptor{plaintext: []byte("rotation-secret")})
	r.rotationWebhookClient = server.Client()
	oldKey, newKey, project := domain.NewIDString(), domain.NewIDString(), domain.NewIDString()

	require.NoError(t, r.notifyRotationWebhook(t.Context(), server.URL, []byte("ciphertext"), oldKey, newKey, "strait_secret", "strait_secre", project))

	assert.Empty(t, publicidtest.Bare(body))
	assert.Empty(t, publicidtest.BareHeaders(headers))
	var sent map[string]any
	require.NoError(t, json.Unmarshal(body, &sent))
	assert.Equal(t, publicid.Encode(domain.IDPrefixAPIKey, oldKey), sent["old_key_id"])
	assert.Equal(t, publicid.Encode(domain.IDPrefixAPIKey, newKey), sent["new_key_id"])
	assert.Equal(t, publicid.Encode(domain.IDPrefixProject, project), sent["project_id"])
	assert.Equal(t, "strait_secret", sent["new_key"])
	prefix, _, err := domain.DecodeID(headers.Get("X-Strait-Delivery-Id"))
	require.NoError(t, err)
	assert.Equal(t, domain.IDPrefixWebhookDelivery, prefix)
}
