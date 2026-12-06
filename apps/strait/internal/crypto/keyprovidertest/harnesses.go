package keyprovidertest

import (
	"crypto/rand"
	"encoding/hex"
	"testing"

	"strait/internal/crypto"
	"strait/internal/crypto/kmsfake"

	"github.com/stretchr/testify/require"
)

// Harnesses returns one harness per adapter: the local key and AWS KMS against
// the in-process fake.
func Harnesses() []Harness {
	return []Harness{Local(), KMS()}
}

// Local is the harness for crypto.LocalKeyProvider.
func Local() Harness {
	newProvider := func(t *testing.T, current crypto.Secret, previous ...crypto.Secret) *crypto.LocalKeyProvider {
		t.Helper()
		provider, err := crypto.NewLocalKeyProvider(current, previous...)
		require.NoError(t, err)
		return provider
	}
	return Harness{
		Name: crypto.LocalKeyProviderName,
		New: func(t *testing.T) crypto.KeyProvider {
			t.Helper()
			return newProvider(t, RandomLocalKey(t))
		},
		Rotating: func(t *testing.T) (crypto.KeyProvider, func() crypto.KeyProvider) {
			t.Helper()
			oldKey := RandomLocalKey(t)
			return newProvider(t, oldKey), func() crypto.KeyProvider {
				return newProvider(t, RandomLocalKey(t), oldKey)
			}
		},
		Retiring: func(t *testing.T, scope crypto.KeyScope) (crypto.WrappedKey, func() crypto.KeyProvider) {
			t.Helper()
			old, err := newProvider(t, RandomLocalKey(t)).NewDataKey(t.Context(), scope)
			require.NoError(t, err)
			return old.Wrapped, func() crypto.KeyProvider {
				return newProvider(t, RandomLocalKey(t))
			}
		},
	}
}

// KMS is the harness for crypto.KMSKeyProvider against kmsfake.
func KMS() Harness {
	setup := func(t *testing.T) (*kmsfake.Server, string, *crypto.KMSKeyProvider) {
		t.Helper()
		fake := kmsfake.New()
		t.Cleanup(fake.Close)
		arn := fake.CreateKey()
		provider, err := crypto.NewKMSKeyProvider(fake.Client(), crypto.KMSKeys{Default: arn})
		require.NoError(t, err)
		return fake, arn, provider
	}
	return Harness{
		Name: crypto.KMSKeyProviderName,
		New: func(t *testing.T) crypto.KeyProvider {
			t.Helper()
			_, _, provider := setup(t)
			return provider
		},
		Rotating: func(t *testing.T) (crypto.KeyProvider, func() crypto.KeyProvider) {
			t.Helper()
			fake, arn, provider := setup(t)
			return provider, func() crypto.KeyProvider {
				fake.Rotate(arn)
				return provider
			}
		},
		Retiring: func(t *testing.T, scope crypto.KeyScope) (crypto.WrappedKey, func() crypto.KeyProvider) {
			t.Helper()
			fake, arn, provider := setup(t)
			old, err := provider.NewDataKey(t.Context(), scope)
			require.NoError(t, err)
			fake.Rotate(arn)
			return old.Wrapped, func() crypto.KeyProvider {
				fake.RemoveMaterial(arn, old.Wrapped.KeyVersion)
				return provider
			}
		},
	}
}

// RandomLocalKey returns a new app key for the local provider.
func RandomLocalKey(t *testing.T) crypto.Secret {
	t.Helper()
	raw := make([]byte, 32)
	_, err := rand.Read(raw)
	require.NoError(t, err)
	return crypto.NewSecretString(hex.EncodeToString(raw))
}
