package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestHandleCreateNotificationChannel_Success(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateNotificationChannelFunc: func(_ context.Context, ch *domain.NotificationChannel) error {
			ch.ID = "ch-1"
			require.Equal(t, "slack", ch.ChannelType)
			require.Equal(t, "proj-1", ch.
				ProjectID)

			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"slack","name":"alerts","config":{"webhook_url":"https://hooks.slack.com/services/T00/B00/abc"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
}

func TestHandleCreateNotificationChannel_SuccessDiscord(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateNotificationChannelFunc: func(_ context.Context, ch *domain.NotificationChannel) error {
			ch.ID = "ch-2"
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"discord","name":"alerts","config":{"webhook_url":"https://discord.com/api/webhooks/123/abc"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
}

func TestHandleCreateNotificationChannel_SuccessWebhook(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateNotificationChannelFunc: func(_ context.Context, ch *domain.NotificationChannel) error {
			ch.ID = "ch-3"
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"webhook","name":"alerts","config":{"url":"https://example.com/hook","secret":"s3cret"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
}

func TestHandleCreateNotificationChannel_RejectsCaseVariantDuplicateURL(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"webhook","name":"alerts","config":{"url":"https://example.com/hook","URL":"http://169.254.169.254/latest"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
}

func TestHandleCreateNotificationChannel_RejectsPrivateIP_EVT169(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"slack","name":"alerts","config":{"webhook_url":"http://127.0.0.1/hook"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleCreateNotificationChannel_RejectsLocalhostURL(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"webhook","name":"alerts","config":{"url":"http://localhost:9090/hook"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleCreateNotificationChannel_RejectsMetadataEndpoint(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"discord","name":"alerts","config":{"webhook_url":"http://169.254.169.254/metadata"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleCreateNotificationChannel_RejectsMissingWebhookURL_EVT170(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"slack","name":"alerts","config":{"other":"val"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleCreateNotificationChannel_RejectsMissingURL(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"webhook","name":"alerts","config":{"secret":"s3cret"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleCreateNotificationChannel_RejectsInvalidConfig(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"slack","name":"alerts","config":"not-json-object"}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleCreateNotificationChannel_RejectsMissingProjectID(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"slack","name":"alerts","config":{"webhook_url":"https://hooks.slack.com/services/T00/B00/abc"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, ""))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleCreateNotificationChannel_RejectsUnsupportedChannelType(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"sms","name":"alerts","config":{"to":"+15550100"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleCreateNotificationChannel_Email(t *testing.T) {
	t.Parallel()

	t.Run("INS-081 an email channel is rejected when the server has no email transport", func(t *testing.T) {
		t.Parallel()
		created := false
		ms := &APIStoreMock{
			CreateNotificationChannelFunc: func(_ context.Context, _ *domain.NotificationChannel) error {
				created = true
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		body := `{"channel_type":"email","name":"alerts","config":{"to":"ops@example.com"}}`
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
		require.Equal(t, http.StatusBadRequest, w.Code)
		require.Contains(t, w.Body.String(), "email transport is not configured")
		require.False(t, created, "no channel row may be written without a transport")
	})

	t.Run("INS-081 an email channel is created when the server has an email transport", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			CreateNotificationChannelFunc: func(_ context.Context, ch *domain.NotificationChannel) error {
				ch.ID = "ch-email"
				require.Equal(t, domain.ChannelTypeEmail, ch.ChannelType)
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		srv.config.ResendAPIKey = "re_test_key"
		w := httptest.NewRecorder()
		body := `{"channel_type":"email","name":"alerts","config":{"to":"ops@example.com"}}`
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.NotContains(t, w.Body.String(), "ops@example.com", "the recipient is redacted in responses")
	})

	t.Run("INS-081 an email channel needs a plain recipient address", func(t *testing.T) {
		t.Parallel()
		for name, config := range map[string]string{
			"missing":      `{}`,
			"not a string": `{"to":42}`,
			"not an email": `{"to":"nobody"}`,
			"display name": `{"to":"Ops <ops@example.com>"}`,
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
				srv.config.ResendAPIKey = "re_test_key"
				w := httptest.NewRecorder()
				body := `{"channel_type":"email","name":"alerts","config":` + config + `}`
				srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
				require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			})
		}
	})
}

func TestHandleUpdateNotificationChannel_ValidatesNewConfig_EVT172(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetNotificationChannelFunc: func(_ context.Context, id, projectID string) (*domain.NotificationChannel, error) {
			return &domain.NotificationChannel{
				ID:          id,
				ProjectID:   projectID,
				ChannelType: "slack",
				Name:        "alerts",
				Config:      json.RawMessage(`{"webhook_url":"https://hooks.slack.com/old"}`),
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"config":{"webhook_url":"http://127.0.0.1/hook"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/notification-channels/ch-1", body, "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleUpdateNotificationChannel_AcceptsValidConfig(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetNotificationChannelFunc: func(_ context.Context, id, projectID string) (*domain.NotificationChannel, error) {
			return &domain.NotificationChannel{
				ID:          id,
				ProjectID:   projectID,
				ChannelType: "slack",
				Name:        "alerts",
				Config:      json.RawMessage(`{"webhook_url":"https://hooks.slack.com/old"}`),
			}, nil
		},
		UpdateNotificationChannelFunc: func(_ context.Context, _ *domain.NotificationChannel) error {
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"config":{"webhook_url":"https://hooks.slack.com/services/T00/B00/new"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/notification-channels/ch-1", body, "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandleUpdateNotificationChannel_SkipsValidationWhenConfigUnchanged(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetNotificationChannelFunc: func(_ context.Context, id, projectID string) (*domain.NotificationChannel, error) {
			return &domain.NotificationChannel{
				ID:          id,
				ProjectID:   projectID,
				ChannelType: "slack",
				Name:        "alerts",
				Config:      json.RawMessage(`{"webhook_url":"https://hooks.slack.com/old"}`),
			}, nil
		},
		UpdateNotificationChannelFunc: func(_ context.Context, _ *domain.NotificationChannel) error {
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"name":"new-name"}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/notification-channels/ch-1", body, "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandleUpdateNotificationChannel_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetNotificationChannelFunc: func(_ context.Context, _, _ string) (*domain.NotificationChannel, error) {
			return nil, store.ErrNotificationChannelNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"name":"new-name"}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v2/notification-channels/ch-missing", body, "proj-1"))
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

func TestHandleCreateNotificationChannel_ReturnsConfig(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateNotificationChannelFunc: func(_ context.Context, ch *domain.NotificationChannel) error {
			ch.ID = "ch-1"
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{"channel_type":"slack","name":"alerts","config":{"webhook_url":"https://hooks.slack.com/services/T00/B00/abc"}}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/notification-channels", body, "proj-1"))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)

	var resp map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	if _, ok := resp["config"]; !ok {
		require.Fail(t,

			"response missing config field")
	}
	require.False(t, string(resp["config"]) ==
		"null" || string(resp["config"]) == `""`)
}

func TestHandleGetNotificationChannel_ReturnsConfig(t *testing.T) {
	t.Parallel()
	cfgJSON := json.RawMessage(`{"webhook_url":"https://hooks.slack.com/services/T00/B00/abc"}`)
	ms := &APIStoreMock{
		GetNotificationChannelFunc: func(_ context.Context, _, _ string) (*domain.NotificationChannel, error) {
			return &domain.NotificationChannel{
				ID:          "ch-1",
				ProjectID:   "proj-1",
				ChannelType: "slack",
				Name:        "alerts",
				Config:      cfgJSON,
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/notification-channels/ch-1", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	if _, ok := resp["config"]; !ok {
		require.Fail(t,

			"response missing config field")
	}
	require.Contains(
		t, string(resp["config"]), "webhook_url")
}

func TestHandleListNotificationChannels_ReturnsConfig(t *testing.T) {
	t.Parallel()
	cfgJSON := json.RawMessage(`{"webhook_url":"https://hooks.slack.com/services/T00/B00/abc"}`)
	ms := &APIStoreMock{
		ListNotificationChannelsFunc: func(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{
				{ID: "ch-1", ProjectID: "proj-1", ChannelType: "slack", Name: "alerts", Config: cfgJSON},
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/notification-channels", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Contains(
		t, w.Body.String(), `"config"`)
}

// Regression: notification channel config carries webhook URLs that act as
// bearer secrets (Slack/Discord) and may include explicit secret fields.
// The API must never echo them back to the caller verbatim.

func TestHandleNotificationChannel_ConfigRedactedOnGet_EVT171(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetNotificationChannelFunc: func(_ context.Context, id, projectID string) (*domain.NotificationChannel, error) {
			return &domain.NotificationChannel{
				ID: id, ProjectID: projectID, Name: "alerts",
				ChannelType: domain.ChannelTypeSlack,
				Config:      json.RawMessage(`{"webhook_url":"https://hooks.slack.com/services/T00/B00/SUPER-SECRET-TOKEN"}`),
				Enabled:     true,
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/notification-channels/ch-1", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.NotContains(t, w.Body.String(), "SUPER-SECRET-TOKEN")
	require.NotContains(t, w.Body.String(), "hooks.slack.com")
}

func TestHandleNotificationChannel_ConfigRedactedOnList(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		ListNotificationChannelsFunc: func(_ context.Context, projectID string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{{
				ID: "ch-1", ProjectID: projectID, Name: "alerts",
				ChannelType: domain.ChannelTypeWebhook,
				Config:      json.RawMessage(`{"url":"https://example.com/hook","secret":"LIST-LEAK-SECRET"}`),
				Enabled:     true,
			}}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/notification-channels", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.NotContains(t, w.Body.String(), "LIST-LEAK-SECRET")
}

// The routing key of a PagerDuty channel is in no answer and no audit entry, and a wrong one is refused
// without being repeated.
func TestHandleNotificationChannel_PagerDuty_EVT167(t *testing.T) {
	t.Parallel()
	const key = "R0UT1NGKEYCANARY0123456789ABCDEF"
	valid := `{"routing_key":"` + key + `"}`

	var audited []byte
	stored := domain.NotificationChannel{ID: "ch-1", ProjectID: "proj-1", Name: "on-call", ChannelType: domain.ChannelTypeSlack, Config: json.RawMessage(`{"webhook_url":"https://hooks.slack.com/old"}`), Enabled: true}
	ms := &APIStoreMock{
		CreateNotificationChannelFunc: func(_ context.Context, ch *domain.NotificationChannel) error {
			ch.ID = "ch-1"
			assert.JSONEq(t, valid, string(ch.Config))
			return nil
		},
		GetNotificationChannelFunc: func(context.Context, string, string) (*domain.NotificationChannel, error) {
			ch := stored
			return &ch, nil
		},
		UpdateNotificationChannelFunc: func(_ context.Context, ch *domain.NotificationChannel) error {
			stored = *ch
			return nil
		},
		ListNotificationChannelsFunc: func(context.Context, string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{stored}, nil
		},
		AppendAuditEventsFunc: func(_ context.Context, events ...*domain.AuditEvent) error {
			for _, ev := range events {
				audited = append(audited, ev.Details...)
			}
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	do := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(method, path, body, "proj-1"))
		assert.NotContains(t, w.Body.String(), key, "%s %s", method, path)
		return w
	}

	const channels = "/v2/notification-channels"
	for _, config := range []string{`{}`, `{"routing_key":7}`, `{"routing_key":"` + key + `0"}`} {
		require.Equal(t, http.StatusBadRequest, do(http.MethodPost, channels, `{"channel_type":"pagerduty","name":"on-call","config":`+config+`}`).Code, config)
	}
	require.Equal(t, http.StatusCreated, do(http.MethodPost, channels, `{"channel_type":"pagerduty","name":"on-call","config":`+valid+`}`).Code)
	require.Equal(t, http.StatusBadRequest, do(http.MethodPatch, channels+"/ch-1", `{"channel_type":"pagerduty"}`).Code, "the config of the old type does not fit")
	require.Equal(t, http.StatusOK, do(http.MethodPatch, channels+"/ch-1", `{"channel_type":"pagerduty","config":`+valid+`}`).Code)
	require.JSONEq(t, valid, string(stored.Config))
	for _, path := range []string{channels + "/ch-1", channels} {
		w := do(http.MethodGet, path, "")
		require.Equal(t, http.StatusOK, w.Code)
		require.Contains(t, w.Body.String(), `"routing_key":"***"`)
	}
	require.NotEmpty(t, audited)
	require.NotContains(t, string(audited), key)
}
