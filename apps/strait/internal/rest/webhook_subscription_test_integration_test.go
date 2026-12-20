//go:build integration

package rest

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil"
)

// testedRequest is what a webhook receiver saw of one test delivery.
type testedRequest struct {
	uri       string
	body      []byte
	timestamp string
	signature string
}

// webhookReceiver records every request it is sent.
type webhookReceiver struct {
	mu       sync.Mutex
	requests []testedRequest
	server   *httptest.Server
}

func newWebhookReceiver(t *testing.T) *webhookReceiver {
	t.Helper()
	r := &webhookReceiver{}
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.requests = append(r.requests, testedRequest{
			uri: req.URL.RequestURI(), body: body,
			timestamp: req.Header.Get("X-Strait-Timestamp"), signature: req.Header.Get("X-Strait-Signature"),
		})
		r.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(r.server.Close)
	return r
}

func (r *webhookReceiver) received() []testedRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]testedRequest(nil), r.requests...)
}

// subscriptionTestAPI is the app-role API with webhook secrets encrypted, a
// project for the caller and one for someone else, and the caller's key.
type subscriptionTestAPI struct {
	api           appRoleAPI
	enc           *straitcrypto.Encryptor
	mine, theirs  string
	key           string
	receiver      *webhookReceiver
	signingSecret string
	subscription  string
}

func newSubscriptionTestAPI(t *testing.T) *subscriptionTestAPI {
	t.Helper()
	ctx := context.Background()
	api := newAppRoleAPI(t)
	enc, err := straitcrypto.NewEncryptor(strings.Repeat("k", 32))
	require.NoError(t, err)
	api.srv.encryptor = enc
	// The receiver listens on loopback, which the guard refuses unless private
	// endpoints are allowed.
	api.srv.config.AllowPrivateEndpoints = true

	s := &subscriptionTestAPI{
		api: api, enc: enc, receiver: newWebhookReceiver(t),
		mine: testutil.ID("whtest-mine"), theirs: testutil.ID("whtest-theirs"),
	}
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: s.mine, OrgID: testutil.ID("whtest-my-org"), Name: "mine"}))
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: s.theirs, OrgID: testutil.ID("whtest-their-org"), Name: "theirs"}))

	rec := api.internal(http.MethodPost, "/v2/api-keys", s.mine,
		`{"project_id":"`+s.mine+`","name":"webhook-test","scopes":["webhooks:read","webhooks:write"],"expires_in_days":1}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var key CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &key))
	s.key = key.Key

	rec = s.send(http.MethodPost, "/v2/webhook-subscriptions",
		`{"project_id":"`+s.mine+`","webhook_url":"`+s.receiver.server.URL+`/hooks/orders?token=abc","event_types":["run.completed"]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var created CreateWebhookSubscriptionResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
	require.NotEmpty(t, created.SigningSecret)
	s.subscription, s.signingSecret = created.ID, created.SigningSecret
	return s
}

// send calls the API with the caller's key.
func (s *subscriptionTestAPI) send(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+s.key)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	publicidtest.Customer(s.api.srv).ServeHTTP(rec, req)
	return rec
}

// storeSubscription writes a subscription row straight to the database, as a
// row saved before a guard was tightened would be, and returns its id.
func (s *subscriptionTestAPI) storeSubscription(t *testing.T, projectID, webhookURL string) string {
	t.Helper()
	sealed, err := s.enc.Encrypt([]byte("whsec_stored"))
	require.NoError(t, err)
	sub := &domain.WebhookSubscription{
		ID: testutil.ID("whtest-sub"), ProjectID: projectID, WebhookURL: webhookURL,
		EventTypes: []string{"run.completed"}, Secret: base64.StdEncoding.EncodeToString(sealed), Active: true,
	}
	require.NoError(t, s.api.admin.CreateWebhookSubscription(context.Background(), sub))
	return sub.ID
}

func TestWebhookSubscriptionTest_EVT356(t *testing.T) {
	t.Run("EVT-356 the test delivery goes to the stored URL, signed with the stored secret", func(t *testing.T) {
		s := newSubscriptionTestAPI(t)

		rec := s.send(http.MethodPost, "/v2/webhook-subscriptions/"+s.subscription+"/test", "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var out map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
		assert.Equal(t, true, out["success"])
		assert.InDelta(t, http.StatusOK, out["status_code"], 0)

		got := s.receiver.received()
		require.Len(t, got, 1)
		assert.Equal(t, "/hooks/orders?token=abc", got[0].uri, "the path and query the API no longer shows are used")
		var payload map[string]any
		require.NoError(t, json.Unmarshal(got[0].body, &payload))
		assert.Equal(t, "webhook.test", payload["type"])
		mac := hmac.New(sha256.New, []byte(s.signingSecret))
		_, _ = mac.Write([]byte(got[0].timestamp + "." + string(got[0].body)))
		assert.Equal(t, "v1="+hex.EncodeToString(mac.Sum(nil)), got[0].signature,
			"the receiver verifies the delivery with the secret it was given at create")
	})

	t.Run("EVT-356 another project's subscription is not found and is not called", func(t *testing.T) {
		s := newSubscriptionTestAPI(t)
		theirs := s.storeSubscription(t, s.theirs, s.receiver.server.URL+"/theirs")

		rec := s.send(http.MethodPost, "/v2/webhook-subscriptions/"+theirs+"/test", "")
		assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		assert.Empty(t, s.receiver.received())
	})

	t.Run("EVT-356 a stored URL the SSRF guard refuses is not called", func(t *testing.T) {
		s := newSubscriptionTestAPI(t)
		// The subscription was saved while private endpoints were allowed; the
		// guard is checked again when the test is sent.
		s.api.srv.config.AllowPrivateEndpoints = false

		rec := s.send(http.MethodPost, "/v2/webhook-subscriptions/"+s.subscription+"/test", "")
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "invalid webhook URL")
		assert.NotContains(t, rec.Body.String(), "127.0.0.1")
		assert.Empty(t, s.receiver.received())
	})
}
