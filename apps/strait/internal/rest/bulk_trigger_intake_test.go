package rest

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestValidateBulkTriggerRequestRejectsTooManyItems(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	items := make([]BulkTriggerItem, srv.config.MaxBulkTriggerItems+1)

	err := srv.validateBulkTriggerRequest(BulkTriggerRequest{Items: items})
	assertStatusError(t, err, http.StatusBadRequest, "maximum 500 items")
}

func TestReadBulkTriggerItemsReportsItemIndex(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	past := time.Now().Add(-time.Minute)

	items, err := srv.readBulkTriggerItems(&domain.Job{ID: "job-1"}, []BulkTriggerItem{{}, {ScheduledAt: &past}, {}})
	assertStatusError(t, err, http.StatusBadRequest, "item 1")
	require.Len(t, items, 1, "the items before the refused one are still admitted in order")
}

func TestReadBulkTriggerItemAppliesPayloadSchema(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	job := &domain.Job{
		ID:            "job-1",
		PayloadSchema: json.RawMessage(`{"type":"object","required":["customer"]}`),
	}

	_, err := srv.readBulkTriggerItem(job, &BulkTriggerItem{Payload: json.RawMessage(`{"order":"1"}`)}, 2)
	assertStatusError(t, err, http.StatusBadRequest, "payload validation failed for item 2")
}
