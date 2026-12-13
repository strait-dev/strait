package record_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// dataOfSize returns a JSON object that encodes to exactly n bytes.
func dataOfSize(t *testing.T, n int) json.RawMessage {
	t.Helper()
	const wrapper = len(`{"v":""}`)
	require.Greater(t, n, wrapper)
	return json.RawMessage(`{"v":"` + strings.Repeat("a", n-wrapper) + `"}`)
}

func TestEntryDataCap(t *testing.T) {
	t.Parallel()

	t.Run("REC-008 data at the cap is stored whole", func(t *testing.T) {
		t.Parallel()
		details := dataOfSize(t, store.RecordDataCapBytes)

		data, err := store.PrepareRecordData("job.created", details, nil, nil)
		require.NoError(t, err)
		assert.Equal(t, string(details), string(data.Stored))
		assert.Empty(t, data.FullHash)
	})

	t.Run("REC-008 one byte over is replaced by a marker that keeps the full hash", func(t *testing.T) {
		t.Parallel()
		details := dataOfSize(t, store.RecordDataCapBytes+1)
		sum := sha256.Sum256(details)

		data, err := store.PrepareRecordData("job.created", details, nil, nil)
		require.NoError(t, err)
		assert.Equal(t, hex.EncodeToString(sum[:]), data.FullHash)
		assert.JSONEq(t, `{
			"_truncated": true,
			"original_bytes": 65537,
			"cap_bytes": 65536,
			"full_sha256": "`+data.FullHash+`",
			"action": "job.created"
		}`, string(data.Stored))
	})

	t.Run("REC-008 data that is not one JSON value is refused", func(t *testing.T) {
		t.Parallel()
		for _, details := range []string{`{`, `{} {}`, `nope`} {
			_, err := store.PrepareRecordData("job.created", json.RawMessage(details), nil, nil)
			require.Error(t, err, details)
		}
	})
}
