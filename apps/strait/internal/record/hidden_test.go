package record_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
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

// The first line of a key is not the secret: what follows it is.
func TestPrivateKeyIsRemovedWhole(t *testing.T) {
	t.Parallel()

	const begin, end, body = "-----BEGIN ", "-----END ", "MIIEvQIBADANBgkq"
	for name, tc := range map[string]struct{ text, want string }{
		"REC-016 a private key goes with its body and the text around it stays": {
			"before " + begin + "RSA PRIVATE KEY-----\n" + body + "\n" + end + "RSA PRIVATE KEY----- after",
			"before [redacted:private_key_block] after",
		},
		"REC-016 a private key that was cut short goes to the end of the text": {
			"before " + begin + "PRIVATE KEY-----\n" + body, "before [redacted:private_key_block]",
		},
		"REC-016 a PGP private key goes with its body": {
			begin + "PGP PRIVATE KEY BLOCK-----\n" + body + "\n" + end + "PGP PRIVATE KEY BLOCK-----",
			"[redacted:private_key_block]",
		},
		"REC-016 two private keys in one text both go": {
			begin + "PRIVATE KEY-----\n" + body + "\n" + end + "PRIVATE KEY----- and " +
				begin + "EC PRIVATE KEY-----\n" + body + "\n" + end + "EC PRIVATE KEY-----",
			"[redacted:private_key_block] and [redacted:private_key_block]",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			details, err := json.Marshal(map[string]string{"note": tc.text})
			require.NoError(t, err)

			data, err := store.PrepareRecordData("job.created", details, nil, nil)
			require.NoError(t, err)
			var got map[string]any
			require.NoError(t, json.Unmarshal(data.Stored, &got))
			assert.Equal(t, tc.want, got["note"])
			assert.NotContains(t, string(data.Stored), body)
		})
	}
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
