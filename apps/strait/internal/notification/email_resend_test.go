package notification

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
)

type recordedResendCall struct {
	method string
	path   string
	auth   string
	idem   string
	body   map[string]any
}

func newFakeResend(t *testing.T, status int, reply string) (srv *httptest.Server, calls func() []recordedResendCall) {
	t.Helper()
	var mu sync.Mutex
	var recorded []recordedResendCall
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		recorded = append(recorded, recordedResendCall{
			method: r.Method,
			path:   r.URL.Path,
			auth:   r.Header.Get("Authorization"),
			idem:   r.Header.Get("Idempotency-Key"),
			body:   body,
		})
		mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(reply))
	}))
	t.Cleanup(srv.Close)
	return srv, func() []recordedResendCall {
		mu.Lock()
		defer mu.Unlock()
		return append([]recordedResendCall(nil), recorded...)
	}
}

func TestResendClient_Send(t *testing.T) {
	t.Parallel()

	t.Run("sends the message with the key and the idempotency header", func(t *testing.T) {
		t.Parallel()
		srv, calls := newFakeResend(t, http.StatusOK, `{"id":"em_1"}`)
		client, err := NewResendClient("re_secret", WithResendBaseURL(srv.URL+"/"))
		require.NoError(t, err)

		err = client.Send(context.Background(), EmailMessage{
			To:             []string{"ops@example.com"},
			From:           "alerts@strait.dev",
			Subject:        "Cost anomaly detected (high)",
			Text:           "body",
			IdempotencyKey: "notification:d-1:cost.anomaly",
		})
		require.NoError(t, err)

		got := calls()
		require.Len(t, got, 1)
		assert.Equal(t, http.MethodPost, got[0].method)
		assert.Equal(t, "/emails", got[0].path)
		assert.Equal(t, "Bearer re_secret", got[0].auth)
		assert.Equal(t, "notification:d-1:cost.anomaly", got[0].idem)
		assert.Equal(t, "alerts@strait.dev", got[0].body["from"])
		assert.Equal(t, []any{"ops@example.com"}, got[0].body["to"])
		assert.Equal(t, "Cost anomaly detected (high)", got[0].body["subject"])
		assert.Equal(t, "body", got[0].body["text"])
	})

	t.Run("a provider error is returned without the api key", func(t *testing.T) {
		t.Parallel()
		srv, _ := newFakeResend(t, http.StatusTooManyRequests, `{"message":"rate limited"}`)
		client, err := NewResendClient("re_secret", WithResendBaseURL(srv.URL))
		require.NoError(t, err)

		err = client.Send(context.Background(), EmailMessage{To: []string{"ops@example.com"}, From: "a@b.dev"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "429")
		assert.NotContains(t, err.Error(), "re_secret")
	})

	t.Run("an unreachable provider returns an error", func(t *testing.T) {
		t.Parallel()
		srv, _ := newFakeResend(t, http.StatusOK, `{}`)
		url := srv.URL
		srv.Close()
		client, err := NewResendClient("re_secret", WithResendBaseURL(url))
		require.NoError(t, err)

		err = client.Send(context.Background(), EmailMessage{To: []string{"ops@example.com"}})
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "re_secret")
	})

	t.Run("a canceled context stops the request", func(t *testing.T) {
		t.Parallel()
		srv, _ := newFakeResend(t, http.StatusOK, `{}`)
		client, err := NewResendClient("re_secret", WithResendBaseURL(srv.URL))
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.Error(t, client.Send(ctx, EmailMessage{To: []string{"ops@example.com"}}))
	})

	t.Run("an empty recipient list is rejected before any request", func(t *testing.T) {
		t.Parallel()
		srv, calls := newFakeResend(t, http.StatusOK, `{}`)
		client, err := NewResendClient("re_secret", WithResendBaseURL(srv.URL))
		require.NoError(t, err)

		require.Error(t, client.Send(context.Background(), EmailMessage{}))
		assert.Empty(t, calls())
	})

	t.Run("a long provider error body is cut", func(t *testing.T) {
		t.Parallel()
		srv, _ := newFakeResend(t, http.StatusBadGateway, strings.Repeat("x", 10_000))
		client, err := NewResendClient("re_secret", WithResendBaseURL(srv.URL))
		require.NoError(t, err)

		err = client.Send(context.Background(), EmailMessage{To: []string{"ops@example.com"}})
		require.Error(t, err)
		assert.Less(t, len(err.Error()), 1_000)
	})
}

func TestNewResendClient_RequiresAPIKey(t *testing.T) {
	t.Parallel()

	_, err := NewResendClient("  ")
	require.ErrorIs(t, err, ErrEmailAPIKeyMissing)
}

func TestEmailSender_SendsAnomalyEmailThroughResend(t *testing.T) {
	t.Parallel()

	srv, calls := newFakeResend(t, http.StatusOK, `{"id":"em_1"}`)
	client, err := NewResendClient("re_secret", WithResendBaseURL(srv.URL))
	require.NoError(t, err)
	sender := NewEmailSenderWithClient(client, "alerts@strait.dev")

	channel := &domain.NotificationChannel{ID: "ch-1", ProjectID: "proj-1", Config: json.RawMessage(`{"to":"ops@example.com"}`)}
	delivery := &domain.NotificationDelivery{
		ID:        "d-9",
		EventType: domain.NotificationEventCostAnomaly,
		Payload:   json.RawMessage(`{"event":"cost.anomaly","project_id":"proj-1","severity":"high","is_top_contributor":true}`),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, sender.Send(ctx, channel, delivery))

	got := calls()
	require.Len(t, got, 1)
	assert.Equal(t, "notification:d-9:"+domain.NotificationEventCostAnomaly, got[0].idem)
	assert.Equal(t, "Cost anomaly detected (high)", got[0].body["subject"])
	text, _ := got[0].body["text"].(string)
	assert.Contains(t, text, "proj-1")
	assert.NotContains(t, text, "0.0x")
}

func TestWorkerDispatch_EmailChannelWithoutTransportFailsWithReason(t *testing.T) {
	t.Parallel()

	w := NewWorker(&stubNotificationStore{}, &http.Client{}, httputil.Strict())
	require.False(t, w.HasSender(domain.ChannelTypeEmail))

	st := &recordingDeliveryStore{
		channel: &domain.NotificationChannel{ID: "ch-1", ProjectID: "proj-1", ChannelType: domain.ChannelTypeEmail, Enabled: true},
	}
	w.store = st
	d := &domain.NotificationDelivery{ID: "d-1", ChannelID: "ch-1", ProjectID: "proj-1", MaxAttempts: 3}
	require.NoError(t, w.dispatch(context.Background(), d))

	require.NotNil(t, st.updated)
	assert.Equal(t, "failed", st.updated.Status)
	assert.Contains(t, st.updated.LastError, "email transport is not configured")
	assert.Nil(t, st.updated.NextRetryAt)
}

type recordingDeliveryStore struct {
	stubNotificationStore

	channel *domain.NotificationChannel
	updated *domain.NotificationDelivery
}

func (s *recordingDeliveryStore) GetNotificationChannel(_ context.Context, _, _ string) (*domain.NotificationChannel, error) {
	return s.channel, nil
}

func (s *recordingDeliveryStore) UpdateClaimedNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) (bool, error) {
	cp := *d
	s.updated = &cp
	return true, nil
}
