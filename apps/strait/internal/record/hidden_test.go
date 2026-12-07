package record_test

import (
	"encoding/json"
	"strings"
	"testing"

	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Secret-shaped values are built from parts so the repository holds none.
var (
	hiddenTestProviderKey = "sk_" + "live_" + strings.Repeat("A1b2", 6)
	hiddenTestJWT         = "ey" + strings.Repeat("J", 24) + "." + strings.Repeat("p", 16) + "." + strings.Repeat("s", 16)
	hiddenTestPEM         = "-----BEGIN " + "PRIVATE KEY-----"
)

func TestSecretShapedValuesAreRemoved(t *testing.T) {
	t.Parallel()

	t.Run("REC-016 provider keys, tokens and PEM blocks are removed at any depth", func(t *testing.T) {
		t.Parallel()
		details, err := json.Marshal(map[string]any{
			"note":   hiddenTestProviderKey,
			"nested": map[string]any{"list": []any{"keep", hiddenTestJWT}},
			"pem":    hiddenTestPEM + "\nabc",
			"plain":  "01987f3e-0000-7000-8000-000000000000",
			"count":  3,
		})
		require.NoError(t, err)

		data, err := store.PrepareRecordData("job.created", details, nil, nil)
		require.NoError(t, err)
		stored := string(data.Stored)
		for _, secret := range []string{hiddenTestProviderKey, hiddenTestJWT, hiddenTestPEM} {
			assert.NotContains(t, stored, secret)
		}
		var got map[string]any
		require.NoError(t, json.Unmarshal(data.Stored, &got))
		assert.Equal(t, "01987f3e-0000-7000-8000-000000000000", got["plain"])
		assert.InDelta(t, 3, got["count"], 0)
		assert.Equal(t, []any{"jwt_like", "private_key_block", "stripe_secret_key"}, got["_redacted"])
	})

	t.Run("REC-016 the caller's value is not changed", func(t *testing.T) {
		t.Parallel()
		value := map[string]any{"nested": map[string]any{"token": hiddenTestProviderKey}}

		redacted, shapes := store.RedactSecretShapes(value)
		assert.Equal(t, []string{"stripe_secret_key"}, shapes)
		assert.Equal(t, hiddenTestProviderKey, value["nested"].(map[string]any)["token"])
		assert.NotEqual(t, value, redacted)
	})

	t.Run("REC-016 data without secrets is stored byte for byte", func(t *testing.T) {
		t.Parallel()
		const details = `{"b":1.0,"a":9007199254740993}`

		data, err := store.PrepareRecordData("job.created", json.RawMessage(details), nil, nil)
		require.NoError(t, err)
		assert.Equal(t, details, string(data.Stored))
	})
}

func TestDeclaredHiddenFields(t *testing.T) {
	t.Parallel()

	hash := func(value []byte) string { return "digest-of-" + string(value) }

	t.Run("REC-016 a declared field holds its keyed hash, in every list item", func(t *testing.T) {
		t.Parallel()
		details := json.RawMessage(`{"payments":[{"card":"4111"},{"card":"4222"}],"keep":"yes"}`)

		data, err := store.PrepareRecordData("job.created", details, []string{"payments.card", "absent.path"}, hash)
		require.NoError(t, err)
		assert.JSONEq(t, `{
			"payments": [{"card": "hmac-sha256:digest-of-\"4111\""}, {"card": "hmac-sha256:digest-of-\"4222\""}],
			"keep": "yes"
		}`, string(data.Stored))
	})

	t.Run("REC-016 with no key the value is replaced by an opaque marker", func(t *testing.T) {
		t.Parallel()

		data, err := store.PrepareRecordData("job.created", json.RawMessage(`{"card":"4111"}`), []string{"card"}, nil)
		require.NoError(t, err)
		assert.JSONEq(t, `{"card":"[hidden]"}`, string(data.Stored))
	})
}

// The full-data digest is returned to readers as data_hash and is unkeyed, so
// it must cover only the data after hiding and redaction. A digest of the
// original data would let a reader guess a hidden value.
func TestSEC031_RecordDigestCoversOnlyRedactedData(t *testing.T) {
	t.Parallel()

	padding := strings.Repeat("x", store.RecordDataCapBytes)
	prepare := func(t *testing.T, card string) string {
		t.Helper()
		details, err := json.Marshal(map[string]any{"card": card, "padding": padding})
		require.NoError(t, err)
		data, err := store.PrepareRecordData("job.created", details, []string{"card"}, nil)
		require.NoError(t, err)
		require.NotEmpty(t, data.FullHash, "the data must be over the cap")
		return data.FullHash
	}

	assert.Equal(t, prepare(t, "4111"), prepare(t, "4222"))
}
