package crypto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHashAPIKey_CRY025(t *testing.T) {
	t.Parallel()
	key := "strait_abc123"
	require.Equal(t, HashToken(TokenKindAPIKey, key), HashAPIKey(key))
	require.NotEqual(t, SHA256Hex([]byte(key)), HashAPIKey(key), "the stored form carries the kind label")
	require.NotEqual(t, HashAPIKey("a"), HashAPIKey("b"))
	require.Len(t, HashAPIKey(key), 64)
}
