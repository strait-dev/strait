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

// EVT-357. A send by prefix stores events for a bounded number of keys. The answer says when keys
// are left and where to continue, and the cursor reaches the store as given, so a caller that sends
// again reaches the keys past the bound.
func TestSendEventByPrefixPaging_EVT357(t *testing.T) {
	t.Parallel()
	const project = "0190d6c4-0000-7000-8000-000000000001"

	t.Run("EVT-357 the answer carries has_more and next_after, and the after parameter reaches the store", func(t *testing.T) {
		t.Parallel()
		var cursors []string
		mock := &APIStoreMock{
			SendPrefixEventsFunc: func(_ context.Context, _ store.ProjectScope, _, after string, _ *domain.KeyEvent) (store.PrefixSend, error) {
				cursors = append(cursors, after)
				if after == "" {
					return store.PrefixSend{Sent: 1000, More: true, Next: "order-1000"}, nil
				}
				return store.PrefixSend{Sent: 3}, nil
			},
		}
		srv := newTestServer(t, mock, nil, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/events", `{"key_prefix":"order-","payload":{}}`, project))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		var first map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &first))
		assert.Equal(t, map[string]any{"sent": float64(1000), "key_prefix": "order-", "has_more": true, "next_after": "order-1000"}, first)

		w = httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/events", `{"key_prefix":"order-","after":"order-1000","payload":{}}`, project))
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		var last map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &last))
		assert.Equal(t, map[string]any{"sent": float64(3), "key_prefix": "order-", "has_more": false}, last, "a last page has no next_after")
		assert.Equal(t, []string{"", "order-1000"}, cursors)
	})
}
