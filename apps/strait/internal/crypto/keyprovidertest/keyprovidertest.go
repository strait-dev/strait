// Package keyprovidertest is the contract every crypto.KeyProvider passes. An
// adapter supplies a Harness and runs Run from its own tests.
package keyprovidertest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
)

// Harness describes one adapter to the suite.
type Harness struct {
	// Name labels the adapter in test names.
	Name string
	// New returns a provider with its own fresh key.
	New func(t *testing.T) crypto.KeyProvider
	// Rotating returns a provider and a function that rotates its wrapping key
	// and returns a provider that sees both the old and the new version.
	Rotating func(t *testing.T) (before crypto.KeyProvider, rotate func() crypto.KeyProvider)
	// Retiring returns a provider whose key was rotated, a data key wrapped
	// before the rotation, and a function that removes the old version and
	// returns the provider that remains.
	Retiring func(t *testing.T, scope crypto.KeyScope) (old crypto.WrappedKey, remove func() crypto.KeyProvider)
}

// Run checks the KeyProvider contract against h.
//
//nolint:maintidx // A contract suite: its length is its list of cases.
func Run(t *testing.T, h Harness) {
	t.Helper()
	scope := crypto.KeyScope{ProjectID: "project-a", EnvironmentID: "environment-a"}

	t.Run("PROJ-064 "+h.Name+" unwraps the data key it wrapped", func(t *testing.T) {
		provider := h.New(t)
		dataKey, err := provider.NewDataKey(t.Context(), scope)
		require.NoError(t, err)

		assert.Equal(t, crypto.DataKeySize, dataKey.Plaintext.Len())
		assert.Equal(t, provider.Name(), dataKey.Wrapped.Provider)
		assert.NotEmpty(t, dataKey.Wrapped.KeyID)
		assert.NotEmpty(t, dataKey.Wrapped.KeyVersion)
		assert.NotContains(t, string(dataKey.Wrapped.Blob), string(dataKey.Plaintext.Reveal()))

		got, err := provider.UnwrapDataKey(t.Context(), scope, dataKey.Wrapped)
		require.NoError(t, err)
		assert.Equal(t, dataKey.Plaintext.Reveal(), got.Reveal())
	})

	runBatch(t, h, scope)

	t.Run("PROJ-058 "+h.Name+" never hands out the same data key twice", func(t *testing.T) {
		provider := h.New(t)
		seen := map[string]bool{}
		for range 32 {
			dataKey, err := provider.NewDataKey(t.Context(), scope)
			require.NoError(t, err)
			plain := string(dataKey.Plaintext.Reveal())
			require.False(t, seen[plain], "data key repeated")
			seen[plain] = true
		}
	})

	t.Run("PROJ-060 "+h.Name+" refuses to unwrap under another scope", func(t *testing.T) {
		provider := h.New(t)
		dataKey, err := provider.NewDataKey(t.Context(), scope)
		require.NoError(t, err)

		for name, other := range map[string]crypto.KeyScope{
			"another environment": {ProjectID: scope.ProjectID, EnvironmentID: "environment-b"},
			"another project":     {ProjectID: "project-b", EnvironmentID: scope.EnvironmentID},
			"project wide":        {ProjectID: scope.ProjectID},
			"shifted boundary":    {ProjectID: "project-aenvironment-a"},
		} {
			got, err := provider.UnwrapDataKey(t.Context(), other, dataKey.Wrapped)
			require.ErrorIs(t, err, crypto.ErrWrappedKeyInvalid, name)
			assert.Zero(t, got.Len(), name)
		}
	})

	t.Run("PROJ-059 "+h.Name+" refuses a changed or truncated wrapped key", func(t *testing.T) {
		provider := h.New(t)
		dataKey, err := provider.NewDataKey(t.Context(), scope)
		require.NoError(t, err)
		blob := dataKey.Wrapped.Blob

		for i := range blob {
			changed := dataKey.Wrapped
			changed.Blob = append([]byte(nil), blob...)
			changed.Blob[i] ^= 0x01
			got, err := provider.UnwrapDataKey(t.Context(), scope, changed)
			require.Error(t, err, "byte %d", i)
			require.Zero(t, got.Len(), "byte %d", i)
		}
		for _, n := range []int{0, 1, len(blob) / 2, len(blob) - 1} {
			changed := dataKey.Wrapped
			changed.Blob = blob[:n]
			_, err := provider.UnwrapDataKey(t.Context(), scope, changed)
			require.ErrorIs(t, err, crypto.ErrWrappedKeyInvalid, "length %d", n)
		}
	})

	t.Run("PROJ-072 "+h.Name+" refuses a data key another provider wrapped", func(t *testing.T) {
		provider := h.New(t)
		dataKey, err := provider.NewDataKey(t.Context(), scope)
		require.NoError(t, err)
		foreign := dataKey.Wrapped
		foreign.Provider = "someone-else"

		_, err = provider.UnwrapDataKey(t.Context(), scope, foreign)

		require.ErrorIs(t, err, crypto.ErrForeignWrappedKey)
	})

	t.Run("PROJ-060 "+h.Name+" requires a project", func(t *testing.T) {
		provider := h.New(t)

		_, err := provider.NewDataKey(t.Context(), crypto.KeyScope{EnvironmentID: "environment-a"})
		require.ErrorIs(t, err, crypto.ErrKeyScope)
		_, err = provider.UnwrapDataKey(t.Context(), crypto.KeyScope{}, crypto.WrappedKey{})
		require.ErrorIs(t, err, crypto.ErrKeyScope)
	})

	t.Run("PROJ-061 "+h.Name+" honors a canceled context", func(t *testing.T) {
		provider := h.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := provider.NewDataKey(ctx, scope)

		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("PROJ-068 "+h.Name+" opens old data keys after a rotation and wraps new ones with the new version", func(t *testing.T) {
		before, rotate := h.Rotating(t)
		old, err := before.NewDataKey(t.Context(), scope)
		require.NoError(t, err)

		after := rotate()
		fresh, err := after.NewDataKey(t.Context(), scope)
		require.NoError(t, err)
		assert.NotEqual(t, old.Wrapped.KeyVersion, fresh.Wrapped.KeyVersion)

		got, err := after.UnwrapDataKey(t.Context(), scope, old.Wrapped)
		require.NoError(t, err)
		assert.Equal(t, old.Plaintext.Reveal(), got.Reveal())
	})

	t.Run("PROJ-069 "+h.Name+" reports a removed key version and still unwraps the others", func(t *testing.T) {
		old, remove := h.Retiring(t, scope)
		remaining := remove()
		fresh, err := remaining.NewDataKey(t.Context(), scope)
		require.NoError(t, err)

		_, err = remaining.UnwrapDataKey(t.Context(), scope, old)
		require.ErrorIs(t, err, crypto.ErrKeyVersionUnavailable)

		_, err = remaining.UnwrapDataKey(t.Context(), scope, fresh.Wrapped)
		require.NoError(t, err)
	})
}

// runBatch checks that a provider which unwraps in batches answers exactly as it
// does one key at a time. A provider that does not is skipped.
//
//nolint:maintidx // A contract suite: its length is its list of cases.
func runBatch(t *testing.T, h Harness, scope crypto.KeyScope) {
	t.Helper()
	if _, ok := h.New(t).(crypto.BatchKeyProvider); !ok {
		return
	}
	newBatch := func(t *testing.T) (crypto.BatchKeyProvider, []crypto.DataKey, []crypto.WrappedKey) {
		t.Helper()
		provider, ok := h.New(t).(crypto.BatchKeyProvider)
		require.True(t, ok)
		const size = 4
		dataKeys := make([]crypto.DataKey, 0, size)
		wrapped := make([]crypto.WrappedKey, 0, size)
		for range size {
			dataKey, err := provider.NewDataKey(t.Context(), scope)
			require.NoError(t, err)
			dataKeys = append(dataKeys, dataKey)
			wrapped = append(wrapped, dataKey.Wrapped)
		}
		return provider, dataKeys, wrapped
	}

	t.Run("PROJ-064 "+h.Name+" unwraps a batch in order", func(t *testing.T) {
		provider, dataKeys, wrapped := newBatch(t)

		got, err := provider.UnwrapDataKeys(t.Context(), scope, wrapped)

		require.NoError(t, err)
		require.Len(t, got, len(dataKeys))
		for i, dataKey := range dataKeys {
			assert.Equal(t, dataKey.Plaintext.Reveal(), got[i].Reveal(), "key %d", i)
		}
	})

	t.Run("PROJ-059 "+h.Name+" returns no key from a batch with a bad one and names it", func(t *testing.T) {
		provider, _, wrapped := newBatch(t)
		changed := append([]byte(nil), wrapped[2].Blob...)
		changed[len(changed)-1] ^= 0x01
		wrapped[2].Blob = changed

		got, err := provider.UnwrapDataKeys(t.Context(), scope, wrapped)

		require.ErrorIs(t, err, crypto.ErrWrappedKeyInvalid)
		var batchErr *crypto.BatchError
		require.ErrorAs(t, err, &batchErr)
		assert.Equal(t, 2, batchErr.Index)
		assert.Empty(t, got)
	})

	t.Run("PROJ-060 "+h.Name+" refuses a batch under another scope or without a project", func(t *testing.T) {
		provider, _, wrapped := newBatch(t)

		got, err := provider.UnwrapDataKeys(t.Context(), crypto.KeyScope{ProjectID: scope.ProjectID, EnvironmentID: "environment-b"}, wrapped)
		require.ErrorIs(t, err, crypto.ErrWrappedKeyInvalid)
		assert.Empty(t, got)

		_, err = provider.UnwrapDataKeys(t.Context(), crypto.KeyScope{}, wrapped)
		require.ErrorIs(t, err, crypto.ErrKeyScope)
	})

	t.Run("PROJ-072 "+h.Name+" refuses a batch holding another provider's key", func(t *testing.T) {
		provider, _, wrapped := newBatch(t)
		wrapped[1].Provider = "someone-else"

		got, err := provider.UnwrapDataKeys(t.Context(), scope, wrapped)

		require.ErrorIs(t, err, crypto.ErrForeignWrappedKey)
		assert.Empty(t, got)
	})

	t.Run("PROJ-061 "+h.Name+" honors a canceled context for a batch", func(t *testing.T) {
		provider, _, wrapped := newBatch(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := provider.UnwrapDataKeys(ctx, scope, wrapped)

		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("PROJ-068 "+h.Name+" unwraps a batch that spans a rotation", func(t *testing.T) {
		before, rotate := h.Rotating(t)
		old, err := before.NewDataKey(t.Context(), scope)
		require.NoError(t, err)
		after, ok := rotate().(crypto.BatchKeyProvider)
		require.True(t, ok)
		fresh, err := after.NewDataKey(t.Context(), scope)
		require.NoError(t, err)

		asked := []crypto.WrappedKey{old.Wrapped, fresh.Wrapped, old.Wrapped}
		got, err := after.UnwrapDataKeys(t.Context(), scope, asked)

		require.NoError(t, err)
		require.Len(t, got, len(asked))
		assert.Equal(t, old.Plaintext.Reveal(), got[0].Reveal())
		assert.Equal(t, fresh.Plaintext.Reveal(), got[1].Reveal())
		assert.Equal(t, old.Plaintext.Reveal(), got[2].Reveal())
	})

	t.Run("PROJ-069 "+h.Name+" names the key of a batch whose version was removed", func(t *testing.T) {
		old, remove := h.Retiring(t, scope)
		remaining, ok := remove().(crypto.BatchKeyProvider)
		require.True(t, ok)
		fresh, err := remaining.NewDataKey(t.Context(), scope)
		require.NoError(t, err)

		got, err := remaining.UnwrapDataKeys(t.Context(), scope, []crypto.WrappedKey{fresh.Wrapped, old})

		require.ErrorIs(t, err, crypto.ErrKeyVersionUnavailable)
		var batchErr *crypto.BatchError
		require.ErrorAs(t, err, &batchErr)
		assert.Equal(t, 1, batchErr.Index)
		assert.Empty(t, got)
	})
}
