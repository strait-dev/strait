package store

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLogDrainAuthConfigSealing(t *testing.T) {
	t.Parallel()

	const headerSecret = "Bearer drain-secret-canary"
	plain := []byte(`{"Authorization":"` + headerSecret + `"}`)
	q := &Queries{secretEncryptionKey: strings.Repeat("k", 32)}

	t.Run("SEC-044 a log drain credential is not stored in plaintext", func(t *testing.T) {
		t.Parallel()
		stored, err := q.sealLogDrainAuthConfig(plain)
		require.NoError(t, err)
		assert.NotContains(t, string(stored), headerSecret)
		assert.NotContains(t, string(stored), "Authorization")
		assert.True(t, json.Valid(stored), "the column is JSONB, so the sealed document must be JSON")

		opened, err := q.openLogDrainAuthConfig(stored)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"Authorization": headerSecret}, opened)
	})

	t.Run("SEC-044 a row written before encryption still opens", func(t *testing.T) {
		t.Parallel()
		opened, err := q.openLogDrainAuthConfig(plain)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"Authorization": headerSecret}, opened)
	})

	t.Run("SEC-044 a different key cannot open a sealed document", func(t *testing.T) {
		t.Parallel()
		stored, err := q.sealLogDrainAuthConfig(plain)
		require.NoError(t, err)

		other := &Queries{secretEncryptionKey: strings.Repeat("z", 32)}
		opened, err := other.openLogDrainAuthConfig(stored)
		if err == nil {
			assert.NotContains(t, opened, "Authorization", "the wrong key must not reveal the credential")
		}
	})

	t.Run("SEC-044 an empty document and a missing key pass through", func(t *testing.T) {
		t.Parallel()
		stored, err := q.sealLogDrainAuthConfig([]byte(`{}`))
		require.NoError(t, err)
		assert.JSONEq(t, `{}`, string(stored))

		none := &Queries{}
		stored, err = none.sealLogDrainAuthConfig(plain)
		require.NoError(t, err)
		assert.JSONEq(t, string(plain), string(stored))
	})

	t.Run("SEC-044 the update patch value is sealed in every encoding the API may pass", func(t *testing.T) {
		t.Parallel()
		for name, v := range map[string]any{"bytes": plain, "raw message": json.RawMessage(plain), "map": map[string]string{"Authorization": headerSecret}} {
			sealed, err := q.sealLogDrainAuthValue(v)
			require.NoError(t, err, name)
			assert.NotContains(t, string(mustBe[[]byte](sealed)), headerSecret, name)
		}
	})
}
