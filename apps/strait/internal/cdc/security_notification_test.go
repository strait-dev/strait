package cdc

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecurityNotificationTriggerPayload pins that a run notification carries
// the run's ids and status, never the run's input or output.
func TestSecurityNotificationTriggerPayload(t *testing.T) {
	t.Run("SEC-035 a run notification holds no run input or output", func(t *testing.T) {
		const canary = "CANARY-RUN-DATA"
		record, err := json.Marshal(map[string]any{
			"id": "run-1", "job_id": "job-1", "project_id": "p1", "status": "failed", "attempt": 2, "error": "boom",
			"payload":  map[string]any{"card": canary},
			"result":   map[string]any{"token": canary},
			"metadata": map[string]any{"secret": canary},
			"output":   canary,
			"headers":  map[string]any{"authorization": canary},
		})
		require.NoError(t, err)

		store := &mockNotificationStore{channels: []domain.NotificationChannel{{ID: "ch-1", ProjectID: "p1", ChannelType: "slack", Enabled: true}}}
		h := NewNotificationTriggerHandler(store, nil)
		require.NoError(t, h.Handle(context.Background(), Message{
			AckID: "ack-1", Action: ActionUpdate, Record: record, Metadata: Metadata{TableName: "job_runs"},
		}))

		require.Len(t, store.deliveries, 1)
		body := string(store.deliveries[0].Payload)
		assert.NotContains(t, body, canary)
		var fields map[string]any
		require.NoError(t, json.Unmarshal(store.deliveries[0].Payload, &fields))
		for key := range fields {
			assert.Contains(t, []string{"event_type", "run_id", "job_id", "project_id", "status", "attempt", "error", "timestamp"}, key,
				"the run notification may carry only ids, status, and the error line")
		}
		assert.False(t, strings.Contains(body, "authorization"))
	})
}
