package api

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// goOnlyEscapes holds runes that Go quoting writes with escapes JSON does not
// have. Colored terminal output carries the first of them.
const goOnlyEscapes = "a\x1b[31m\x00\a\v\U000e0001z"

func TestPublishedPayloads_ValidJSONForAnyText(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)

	decode := func(t *testing.T, raw []byte) map[string]any {
		t.Helper()
		var got map[string]any
		require.NoError(t, json.Unmarshal(raw, &got))
		return got
	}

	t.Run("RUNS-308 SDK stream chunk", func(t *testing.T) {
		t.Parallel()
		raw, err := marshalSDKStreamChunkPayload(goOnlyEscapes, goOnlyEscapes, true, at)
		require.NoError(t, err)

		got := decode(t, raw)
		assert.Equal(t, goOnlyEscapes, got["chunk"])
		assert.Equal(t, goOnlyEscapes, got["stream_id"])
	})

	t.Run("RUNS-308 SDK run event", func(t *testing.T) {
		t.Parallel()
		raw, err := marshalSDKRunEventPayload(domain.EventLog, "run-1", goOnlyEscapes, goOnlyEscapes, json.RawMessage(`{"ok":true}`), at)
		require.NoError(t, err)

		got := decode(t, raw)
		assert.Equal(t, goOnlyEscapes, got["level"])
		assert.Equal(t, goOnlyEscapes, got["message"])
	})

	t.Run("RUNS-308 SDK progress", func(t *testing.T) {
		t.Parallel()
		data, err := marshalSDKProgressData(50, goOnlyEscapes, 1)
		require.NoError(t, err)
		assert.Equal(t, goOnlyEscapes, decode(t, data)["step"])

		raw, err := marshalSDKProgressEventPayload("run-1", goOnlyEscapes, 50, goOnlyEscapes, 1, at)
		require.NoError(t, err)
		got := decode(t, raw)
		assert.Equal(t, goOnlyEscapes, got["message"])
		assert.Equal(t, goOnlyEscapes, mustBe[map[string]any](t, got["data"])["step"])
	})

	t.Run("RUNS-308 trigger audit details", func(t *testing.T) {
		t.Parallel()
		details := immediateTriggerAuditDetails(&domain.JobRun{ID: goOnlyEscapes, TriggeredBy: goOnlyEscapes}, &at, "", false)
		raw, err := (&Server{}).marshalAndCapDetails(context.Background(), domain.AuditActionJobTriggered, details)
		require.NoError(t, err)

		got := decode(t, raw)
		assert.Equal(t, goOnlyEscapes, got["run_id"])
		assert.Equal(t, goOnlyEscapes, got["triggered_by"])
	})

	t.Run("EVT-292 event trigger status change", func(t *testing.T) {
		t.Parallel()
		raw, err := marshalTriggerStatusChangePayload(&domain.EventTrigger{
			ID: "t-1", EventKey: goOnlyEscapes, Error: goOnlyEscapes,
		}, at)
		require.NoError(t, err)

		got := decode(t, raw)
		assert.Equal(t, goOnlyEscapes, got["event_key"])
		assert.Equal(t, goOnlyEscapes, got["error"])
	})
}
