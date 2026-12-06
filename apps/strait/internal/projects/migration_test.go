package projects_test

import (
	"encoding/hex"
	"testing"

	"strait/internal/crypto"
	"strait/internal/crypto/kmsfake"
	"strait/internal/projects"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Values encrypted directly with the application key are not envelopes. They
// are read by the code that wrote them; a key provider opens only what it
// sealed, so there is no silent fallback from one scheme to the other.
func TestAppKeyAndEnvelopeSchemesStaySeparate(t *testing.T) {
	t.Parallel()
	const appKey = "0123456789abcdef0123456789abcdef"

	encryptor, err := crypto.NewEncryptor(appKey)
	require.NoError(t, err)
	raw, err := encryptor.Encrypt([]byte("legacy value"))
	require.NoError(t, err)
	field, err := crypto.EncryptField(encryptor, "legacy value")
	require.NoError(t, err)

	for name, stored := range map[string][]byte{
		"raw nonce and ciphertext": raw,
		"hex column form":          []byte(hex.EncodeToString(raw)),
		"enc:v1 field form":        []byte(field),
		"plaintext":                []byte("legacy value"),
	} {
		t.Run("PROJ-072 "+name+" is refused as an envelope", func(t *testing.T) {
			t.Parallel()
			sealed, err := projects.ParseSealed(stored)

			require.ErrorIs(t, err, projects.ErrSealedInvalid)
			assert.Equal(t, projects.Sealed{}, sealed)
		})
	}

	t.Run("PROJ-072 the application key still reads what it encrypted directly", func(t *testing.T) {
		t.Parallel()
		got, err := crypto.DecryptField(encryptor, field)

		require.NoError(t, err)
		assert.Equal(t, "legacy value", got)
	})

	t.Run("PROJ-072 each key provider opens only what it sealed", func(t *testing.T) {
		t.Parallel()
		localKeys, err := crypto.NewLocalKeyProvider(crypto.NewSecretString(appKey))
		require.NoError(t, err)
		fake := kmsfake.New()
		t.Cleanup(fake.Close)
		kmsKeys, err := crypto.NewKMSKeyProvider(fake.Client(), crypto.KMSKeys{Default: fake.CreateKey()})
		require.NoError(t, err)
		local, cloud := projects.NewSealer(localKeys), projects.NewSealer(kmsKeys)

		fromLocal, err := local.Seal(t.Context(), sealScope, []byte("v"))
		require.NoError(t, err)
		fromKMS, err := cloud.Seal(t.Context(), sealScope, []byte("v"))
		require.NoError(t, err)

		_, err = cloud.Open(t.Context(), sealScope, fromLocal)
		require.ErrorIs(t, err, projects.ErrSealedByOtherProvider)
		_, err = local.Open(t.Context(), sealScope, fromKMS)
		require.ErrorIs(t, err, projects.ErrSealedByOtherProvider)
	})
}
