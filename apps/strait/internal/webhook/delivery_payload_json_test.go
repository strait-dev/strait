package webhook

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestDeliveryFallbackPayload_ValidJSONForAnyID(t *testing.T) {
	t.Parallel()

	t.Run("EVT-292 keeps ids with control characters", func(t *testing.T) {
		t.Parallel()
		const id = "a\x00\a\v\U000e0001z"
		raw := marshalDeliveryFallbackPayload(&domain.WebhookDelivery{ID: id, EventTriggerID: id})

		var got map[string]string
		require.NoError(t, json.Unmarshal(raw, &got))
		assert.Equal(t, map[string]string{"trigger_id": id, "delivery_id": id}, got)
	})
}
