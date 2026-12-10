//go:build integration

package notification_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/notification"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type resendCall struct {
	idem string
	body map[string]any
}

func fakeResendServer(t *testing.T) (*httptest.Server, func() []resendCall) {
	t.Helper()
	var mu sync.Mutex
	var calls []resendCall
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		calls = append(calls, resendCall{idem: r.Header.Get("Idempotency-Key"), body: body})
		mu.Unlock()
		_, _ = w.Write([]byte(`{"id":"em_1"}`))
	}))
	t.Cleanup(srv.Close)
	return srv, func() []resendCall {
		mu.Lock()
		defer mu.Unlock()
		return append([]resendCall(nil), calls...)
	}
}

func runWorkerOnce(t *testing.T, w *notification.Worker) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w.Start(ctx)
	time.Sleep(500 * time.Millisecond)
	cancel()
	w.Stop()
}

func TestEmailChannelDeliversNotificationAndAnomalyEmailEndToEnd(t *testing.T) {
	ctx := context.Background()
	st := mustStore(t)
	mustClean(t, ctx)

	srv, calls := fakeResendServer(t)
	client, err := notification.NewResendClient("re_test", notification.WithResendBaseURL(srv.URL))
	require.NoError(t, err)

	projectID := testutil.ID("proj-email-e2e")
	ch := makeChannel(projectID, domain.ChannelTypeEmail, "ops", json.RawMessage(`{"to":"ops@example.com"}`))
	require.NoError(t, st.CreateNotificationChannel(ctx, ch))

	anomaly := makeDelivery(ch.ID, projectID, domain.NotificationEventCostAnomaly,
		json.RawMessage(`{"event":"cost.anomaly","project_id":"`+projectID+`","severity":"critical","is_top_contributor":true}`))
	budget := makeDelivery(ch.ID, projectID, domain.NotificationEventBudgetThreshold,
		json.RawMessage(`{"project_id":"`+projectID+`","threshold_pct":80,"daily_cost_microusd":80000,"limit_microusd":100000}`))
	require.NoError(t, st.CreateNotificationDelivery(ctx, anomaly))
	require.NoError(t, st.CreateNotificationDelivery(ctx, budget))

	w := notification.NewWorkerWithEmail(st, &http.Client{}, httputil.Strict(), client, "alerts@strait.dev")
	runWorkerOnce(t, w)

	got := calls()
	require.Len(t, got, 2)
	keys := map[string]bool{}
	for _, c := range got {
		keys[c.idem] = true
		assert.Equal(t, []any{"ops@example.com"}, c.body["to"])
		assert.Equal(t, "alerts@strait.dev", c.body["from"])
	}
	assert.True(t, keys["notification:"+anomaly.ID+":"+domain.NotificationEventCostAnomaly])
	assert.True(t, keys["notification:"+budget.ID+":"+domain.NotificationEventBudgetThreshold])

	deliveries, err := st.ListNotificationDeliveriesScoped(ctx, testutil.AccessProjectScope(projectID), 10, nil)
	require.NoError(t, err)
	require.Len(t, deliveries, 2)
	for _, d := range deliveries {
		assert.Equal(t, "delivered", d.Status)
	}
}

func TestEmailChannelWithoutTransportEndsFailedWithReason(t *testing.T) {
	ctx := context.Background()
	st := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-email-none")
	ch := makeChannel(projectID, domain.ChannelTypeEmail, "ops", json.RawMessage(`{"to":"ops@example.com"}`))
	require.NoError(t, st.CreateNotificationChannel(ctx, ch))
	d := makeDelivery(ch.ID, projectID, domain.NotificationEventCostAnomaly, json.RawMessage(`{"severity":"high"}`))
	require.NoError(t, st.CreateNotificationDelivery(ctx, d))

	runWorkerOnce(t, notification.NewWorkerWithEmail(st, &http.Client{}, httputil.Strict(), nil, ""))

	deliveries, err := st.ListNotificationDeliveriesScoped(ctx, testutil.AccessProjectScope(projectID), 10, nil)
	require.NoError(t, err)
	require.Len(t, deliveries, 1)
	assert.Equal(t, "failed", deliveries[0].Status)
	assert.Contains(t, deliveries[0].LastError, "email transport is not configured")
}
