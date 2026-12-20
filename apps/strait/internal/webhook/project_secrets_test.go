package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type projectSecret struct {
	current, previous string
	expires           *time.Time
	err               error
}

type projectSecrets struct {
	mu    sync.Mutex
	of    map[string]projectSecret
	reads int
}

func (s *projectSecrets) OpenProjectWebhookSecrets(_ context.Context, scope store.ProjectScope) (current, previous string, expires *time.Time, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	secret := s.of[scope.ProjectID()]
	return secret.current, secret.previous, secret.expires, secret.err
}

type receivedRequest struct {
	header http.Header
	body   []byte
}

// receiver answers 200 and keeps each request.
func receiver(t *testing.T) (url string, received func() []receivedRequest) {
	t.Helper()
	var (
		mu       sync.Mutex
		requests []receivedRequest
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		mu.Lock()
		defer mu.Unlock()
		requests = append(requests, receivedRequest{r.Header.Clone(), body})
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	return server.URL, func() []receivedRequest {
		mu.Lock()
		defer mu.Unlock()
		return requests
	}
}

func unsubscribedDelivery(url, project string) domain.WebhookDelivery {
	return domain.WebhookDelivery{
		ID: uuid.NewString(), ProjectID: project, WebhookURL: url, Payload: json.RawMessage(`{"status":"completed"}`),
		Status: domain.WebhookStatusPending, MaxAttempts: 3,
	}
}

func TestProjectSecretSignsDeliveriesOfNoSubscription(t *testing.T) {
	t.Parallel()
	later, earlier := time.Now().Add(time.Hour), time.Now().Add(-time.Hour)
	project := uuid.NewString()

	for name, tc := range map[string]struct {
		secret    projectSecret
		rowSecret string
		signer    string
		old       string
	}{
		"its secret":                          {secret: projectSecret{current: "now"}, signer: "now"},
		"both secrets during a rotation":      {secret: projectSecret{current: "now", previous: "before", expires: &later}, signer: "now", old: "before"},
		"only the new one after the grace":    {secret: projectSecret{current: "now", previous: "before", expires: &earlier}, signer: "now"},
		"before the secret of the row":        {secret: projectSecret{current: "now"}, rowSecret: "row", signer: "now"},
		"the row's when the project has none": {rowSecret: "row", signer: "row"},
		"nothing when there is no secret":     {},
	} {
		for kind, trigger := range map[string]string{"job webhook": "", "event wait": "evt:1"} {
			t.Run(kind+" "+name, func(t *testing.T) {
				t.Parallel()
				url, received := receiver(t)
				worker := NewDeliveryWorker(&mockDeliveryStore{}, slog.New(slog.DiscardHandler), WithAllowPrivateEndpoints(true),
					WithProjectWebhookSecrets(&projectSecrets{of: map[string]projectSecret{project: tc.secret}}))
				d := unsubscribedDelivery(url, project)
				d.WebhookSecret, d.EventTriggerID = tc.rowSecret, trigger

				worker.attemptDelivery(t.Context(), &d)

				require.Equal(t, domain.WebhookStatusDelivered, d.Status, d.LastError)
				require.Len(t, received(), 1)
				got := received()[0]
				sign := func(secret string) string {
					if secret == "" {
						return ""
					}
					return "v1=" + ComputeTimestampedHMACSHA256(secret, got.header.Get("X-Strait-Timestamp"), got.body)
				}
				assert.Equal(t, sign(tc.signer), got.header.Get("X-Strait-Signature"))
				assert.Equal(t, sign(tc.old), got.header.Get("X-Strait-Signature-Old"))
			})
		}
	}
}

func TestProjectSecretThatCannotBeReadSendsNothing(t *testing.T) {
	t.Parallel()
	project := uuid.NewString()
	url, received := receiver(t)
	worker := NewDeliveryWorker(&mockDeliveryStore{}, slog.New(slog.DiscardHandler), WithAllowPrivateEndpoints(true),
		WithProjectWebhookSecrets(&projectSecrets{of: map[string]projectSecret{project: {err: errors.New("bad key hunter2")}}}))
	d := unsubscribedDelivery(url, project)

	worker.attemptDelivery(t.Context(), &d)

	assert.Empty(t, received())
	assert.Equal(t, domain.WebhookStatusPending, d.Status, "it is tried again")
	assert.Equal(t, "project webhook signing secret unavailable", d.LastError)
}

func TestABatchWithASignedProjectIsSentOneByOne(t *testing.T) {
	t.Parallel()
	signed, unsigned := uuid.NewString(), uuid.NewString()

	for name, tc := range map[string]struct {
		projects     []string
		wantRequests int
		wantSigned   int
	}{
		"no secret":          {projects: []string{unsigned, unsigned, unsigned}, wantRequests: 1},
		"one project of two": {projects: []string{unsigned, signed, unsigned}, wantRequests: 3, wantSigned: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url, received := receiver(t)
			secrets := &projectSecrets{of: map[string]projectSecret{signed: {current: "now"}}}
			worker := NewDeliveryWorker(&mockDeliveryStore{}, slog.New(slog.DiscardHandler), WithAllowPrivateEndpoints(true),
				WithBatchByURL(true), WithProjectWebhookSecrets(secrets))
			deliveries := make([]domain.WebhookDelivery, 0, len(tc.projects))
			for _, project := range tc.projects {
				d := unsubscribedDelivery(url, project)
				d.OrgID = "org"
				deliveries = append(deliveries, d)
			}
			units := worker.deliveryUnits(deliveries)
			require.Len(t, units, 1)

			worker.send(t.Context(), units[0])

			require.Len(t, received(), tc.wantRequests)
			signatures := 0
			for _, request := range received() {
				if request.header.Get("X-Strait-Signature") != "" {
					signatures++
				}
			}
			assert.Equal(t, tc.wantSigned, signatures)
			if tc.wantSigned == 0 {
				assert.Equal(t, 1, secrets.reads, "one read for each project of the batch")
			}
			for _, d := range units[0].deliveries {
				assert.Equal(t, domain.WebhookStatusDelivered, d.Status)
			}
		})
	}
}
