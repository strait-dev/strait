package crypto_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/crypto/keyprovidertest"
	"strait/internal/crypto/kmsfake"
)

func TestKeyProviderContract(t *testing.T) {
	t.Parallel()
	for _, harness := range keyprovidertest.Harnesses() {
		t.Run(harness.Name, func(t *testing.T) {
			t.Parallel()
			keyprovidertest.Run(t, harness)
		})
	}
}

func TestLocalKeyProviderRefusesWeakKeys(t *testing.T) {
	t.Parallel()
	strong := crypto.NewSecretString("0123456789abcdef0123456789abcdef")

	for name, keys := range map[string][]crypto.Secret{
		"no key":             {{}},
		"one byte short":     {crypto.NewSecretString("0123456789abcdef0123456789abcde")},
		"short previous key": {strong, crypto.NewSecretString("old")},
	} {
		_, err := crypto.NewLocalKeyProvider(keys[0], keys[1:]...)
		require.ErrorIs(t, err, crypto.ErrInvalidLocalKey, name)
	}

	_, err := crypto.NewLocalKeyProvider(strong, crypto.Secret{})
	require.NoError(t, err, "an empty previous entry is ignored")
}

func TestKMSKeyProviderKeySelection(t *testing.T) { //nolint:tparallel // The subtests read the shared fake's last request.
	t.Parallel()
	fake := kmsfake.New()
	t.Cleanup(fake.Close)
	shared, production := fake.CreateKey(), fake.CreateKey()
	provider, err := crypto.NewKMSKeyProvider(fake.Client(), shared)
	require.NoError(t, err)

	t.Run("PROJ-060 each environment's data keys are wrapped by its own KMS key", func(t *testing.T) { //nolint:paralleltest // The subtests read the shared fake's last request.
		prd, err := provider.NewDataKey(t.Context(), crypto.KeyScope{ProjectID: "p", EnvironmentID: "env-prd", KeyID: production})
		require.NoError(t, err)
		dev, err := provider.NewDataKey(t.Context(), crypto.KeyScope{ProjectID: "p", EnvironmentID: "env-dev"})
		require.NoError(t, err)
		wide, err := provider.NewDataKey(t.Context(), crypto.KeyScope{ProjectID: "p"})
		require.NoError(t, err)

		assert.Equal(t, production, prd.Wrapped.KeyID)
		assert.Equal(t, shared, dev.Wrapped.KeyID)
		assert.Equal(t, shared, wide.Wrapped.KeyID)
	})

	t.Run("PROJ-060 the encryption context carries the project and environment", func(t *testing.T) { //nolint:paralleltest // The subtests read the shared fake's last request.
		scope := crypto.KeyScope{ProjectID: "project-ctx", EnvironmentID: "env-ctx"}
		_, err := provider.NewDataKey(t.Context(), scope)
		require.NoError(t, err)

		requests := fake.Requests()
		assert.Equal(t, map[string]string{
			"strait:project_id":     "project-ctx",
			"strait:environment_id": "env-ctx",
		}, requests[len(requests)-1].EncryptionContext)
	})

	t.Run("PROJ-065 the key version is the id of the KMS key material", func(t *testing.T) { //nolint:paralleltest // The subtests read the shared fake's last request.
		dataKey, err := provider.NewDataKey(t.Context(), crypto.KeyScope{ProjectID: "p"})
		require.NoError(t, err)

		assert.Equal(t, fake.CurrentMaterial(shared), dataKey.Wrapped.KeyVersion)
	})

	t.Run("PROJ-063 a KMS provider needs a default key", func(t *testing.T) { //nolint:paralleltest // The subtests read the shared fake's last request.
		_, err := crypto.NewKMSKeyProvider(fake.Client(), "")
		require.Error(t, err)
	})
}

func TestKMSKeyProviderErrors(t *testing.T) {
	t.Parallel()
	scope := crypto.KeyScope{ProjectID: "p", EnvironmentID: "e"}

	setup := func(t *testing.T) (*kmsfake.Server, string, *crypto.KMSKeyProvider, crypto.WrappedKey) {
		t.Helper()
		fake := kmsfake.New()
		t.Cleanup(fake.Close)
		arn := fake.CreateKey()
		provider, err := crypto.NewKMSKeyProvider(fake.Client(), arn)
		require.NoError(t, err)
		dataKey, err := provider.NewDataKey(t.Context(), scope)
		require.NoError(t, err)
		return fake, arn, provider, dataKey.Wrapped
	}

	cases := map[string]struct {
		breakStore func(fake *kmsfake.Server, arn string)
		want       []error
		wantOpen   []error
	}{
		"internal failure": {
			breakStore: func(f *kmsfake.Server, _ string) { f.Fail("KMSInternalException", -1) },
			want:       []error{crypto.ErrKeyStoreUnavailable},
		},
		"throttled": {
			breakStore: func(f *kmsfake.Server, _ string) { f.Fail("ThrottlingException", -1) },
			want:       []error{crypto.ErrKeyStoreThrottled},
		},
		"access denied": {
			breakStore: func(f *kmsfake.Server, _ string) { f.Fail("AccessDeniedException", -1) },
			want:       []error{crypto.ErrKeyAccessDenied},
		},
		"key disabled": {
			breakStore: func(f *kmsfake.Server, arn string) { f.Disable(arn) },
			want:       []error{crypto.ErrKeyDisabled},
		},
		"key pending deletion": {
			breakStore: func(f *kmsfake.Server, arn string) { f.ScheduleDeletion(arn) },
			want:       []error{crypto.ErrKeyDeleted},
			wantOpen:   []error{crypto.ErrKeyDeleted, crypto.ErrKeyVersionUnavailable},
		},
		"key deleted": {
			breakStore: func(f *kmsfake.Server, arn string) { f.Delete(arn) },
			want:       []error{crypto.ErrKeyDeleted},
			wantOpen:   []error{crypto.ErrKeyDeleted, crypto.ErrKeyVersionUnavailable},
		},
	}
	for name, tc := range cases {
		t.Run("PROJ-061 PROJ-062 "+name+" is a typed error on wrap and unwrap", func(t *testing.T) {
			t.Parallel()
			fake, arn, provider, wrapped := setup(t)
			tc.breakStore(fake, arn)

			_, wrapErr := provider.NewDataKey(t.Context(), scope)
			for _, want := range tc.want {
				require.ErrorIs(t, wrapErr, want)
			}

			_, unwrapErr := provider.UnwrapDataKey(t.Context(), scope, wrapped)
			wantOpen := tc.wantOpen
			if wantOpen == nil {
				wantOpen = tc.want
			}
			for _, want := range wantOpen {
				require.ErrorIs(t, unwrapErr, want)
			}
		})
	}

	t.Run("PROJ-061 an unreachable endpoint is ErrKeyStoreUnavailable", func(t *testing.T) {
		t.Parallel()
		fake := kmsfake.New()
		client := fake.Client()
		arn := fake.CreateKey()
		fake.Close()
		provider, err := crypto.NewKMSKeyProvider(client, arn)
		require.NoError(t, err)

		_, err = provider.NewDataKey(t.Context(), scope)

		require.ErrorIs(t, err, crypto.ErrKeyStoreUnavailable)
	})

	t.Run("PROJ-061 a slow key store is ErrKeyStoreTimeout at the caller's deadline", func(t *testing.T) {
		t.Parallel()
		fake, _, provider, _ := setup(t)
		fake.Delay(time.Minute)
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		_, err := provider.NewDataKey(ctx, scope)

		require.ErrorIs(t, err, crypto.ErrKeyStoreTimeout)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("CRY-035 a service message that quotes the request never reaches the error", func(t *testing.T) {
		t.Parallel()
		fake, _, provider, wrapped := setup(t)
		fake.EchoRequestInErrors()
		fake.Fail("KMSInternalException", -1)

		_, err := provider.UnwrapDataKey(t.Context(), scope, wrapped)

		require.Error(t, err)
		assert.NotContains(t, err.Error(), "CiphertextBlob")
		assert.NotContains(t, err.Error(), "EncryptionContext")
		assert.Contains(t, err.Error(), "KMSInternalException", "the error code is kept for operators")
	})
}
