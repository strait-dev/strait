//go:build integration

package store_test

import (
	"testing"

	"strait/internal/crypto"
	"strait/internal/projects"
	"strait/internal/store"

	"github.com/stretchr/testify/require"
)

// testSealer seals with the local key provider, as a self-hosted server does.
func testSealer(t *testing.T) store.ValueSealer {
	t.Helper()
	provider, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("0123456789abcdef0123456789abcdef"))
	require.NoError(t, err)
	return projects.NewStoreSealer(projects.NewSealer(provider))
}
