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
	"strait/internal/publicid"
)

// The list of the deliveries to one webhook holds no delivery to another one, and the id of another kind of thing
// lists nothing rather than everything.
func TestWebhookDeliveriesOfOneSubscription_REST127(t *testing.T) {
	t.Parallel()
	const mine, other = "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a01", "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a02"
	srv := newTestServer(t, &APIStoreMock{
		ListWebhookDeliveriesFunc: func(context.Context, string, string, int, *domain.PageCursor) ([]domain.WebhookDelivery, error) {
			return []domain.WebhookDelivery{{ID: "d1", SubscriptionID: mine}, {ID: "d2", SubscriptionID: other}}, nil
		},
	}, &mockQueue{}, nil)
	list := func(id string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/webhook-deliveries?subscription_id="+id, "", "proj-1"))
		return w
	}

	answer := list(publicid.Encode(domain.IDPrefixWebhookSubscription, mine))
	require.Equal(t, http.StatusOK, answer.Code, answer.Body.String())
	var page Page[WebhookDelivery]
	require.NoError(t, json.Unmarshal(answer.Body.Bytes(), &page))
	require.Len(t, page.Data, 1)
	assert.Equal(t, "d1", page.Data[0].ID)

	assert.Equal(t, http.StatusNotFound, list(publicid.Encode(domain.IDPrefixRun, mine)).Code)
}
