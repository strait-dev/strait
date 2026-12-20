//go:build integration

package notification_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/notification"
	"strait/internal/publicid"
	"strait/internal/testutil"
)

type sendFunc func(*http.Request) (*http.Response, error)

func (f sendFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// The database takes the channel type, its routing key is sealed at rest after a create and after an
// update, and the worker opens it for the request only.
func TestPagerDutyChannelIsSealedAndSent_EVT167(t *testing.T) {
	const firstKey, secondKey = "R0UT1NGKEYCANARY0123456789ABCDEF", "SEC0NDKEYCANARY0123456789ABCDEF0"
	ctx := context.Background()
	st := mustStore(t)
	mustClean(t, ctx)
	st.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")

	projectID := testutil.ID("proj-pagerduty")
	ch := makeChannel(projectID, domain.ChannelTypePagerDuty, "on-call", json.RawMessage(`{"routing_key":"`+firstKey+`"}`))
	require.NoError(t, st.CreateNotificationChannel(ctx, ch))
	stored := func() string {
		var config []byte
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT config FROM notification_channels WHERE id = $1`, ch.ID).Scan(&config))
		return string(config)
	}
	assert.NotEmpty(t, stored())
	assert.NotContains(t, stored(), firstKey)
	assert.NotContains(t, stored(), "routing_key")

	ch.Config = json.RawMessage(`{"routing_key":"` + secondKey + `"}`)
	require.NoError(t, st.UpdateNotificationChannelScoped(ctx, testutil.AccessProjectScope(projectID), ch))
	assert.NotContains(t, stored(), secondKey)
	assert.NotContains(t, stored(), "routing_key")

	d := makeDelivery(ch.ID, projectID, "run.failed", json.RawMessage(`{"run_id":"run-1"}`))
	require.NoError(t, st.CreateNotificationDelivery(ctx, d))
	sent := make(chan map[string]any, 1)
	client := &http.Client{Transport: sendFunc(func(r *http.Request) (*http.Response, error) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		var event map[string]any
		if err := json.Unmarshal(raw, &event); err != nil {
			return nil, err
		}
		sent <- event
		return &http.Response{StatusCode: http.StatusAccepted, Header: http.Header{}, Body: http.NoBody}, nil
	})}
	runWorkerOnce(t, notification.NewWorker(st, client, httputil.Strict()))

	require.Len(t, sent, 1)
	event := <-sent
	assert.Equal(t, secondKey, event["routing_key"])
	assert.Equal(t, publicid.Encode(domain.IDPrefixNotificationDelivery, d.ID), event["dedup_key"])
	deliveries, err := st.ListNotificationDeliveriesScoped(ctx, testutil.AccessProjectScope(projectID), 10, nil)
	require.NoError(t, err)
	require.Len(t, deliveries, 1)
	assert.Equal(t, "delivered", deliveries[0].Status)
}
