package domain

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecretValueRevealString covers the immutable-string reveal: it equals
// string(Reveal()), does not alias caller-owned bytes, and keeps redaction
// unchanged for the zero value and the populated value.
func TestSecretValueRevealString(t *testing.T) {
	t.Parallel()

	const plain = "sk-live-4f9a2c71"
	source := []byte(plain)
	secret := NewSecretValue(source)

	assert.Equal(t, string(secret.Reveal()), secret.RevealString())
	assert.Equal(t, plain, secret.RevealString())

	// Mutating the caller's slice after construction does not change the secret.
	source[0] = 'X'
	assert.Equal(t, plain, secret.RevealString())

	// Mutating a slice returned by Reveal does not change the secret.
	revealed := secret.Reveal()
	revealed[0] = 'Y'
	assert.Equal(t, plain, secret.RevealString())

	assert.Empty(t, SecretValue{}.RevealString())
	assert.Equal(t, string(SecretValue{}.Reveal()), SecretValue{}.RevealString())

	asJSON, err := json.Marshal(secret)
	require.NoError(t, err)
	assert.JSONEq(t, `"[sealed]"`, string(asJSON))
	assert.Equal(t, "[sealed]", secret.String())
	assert.Equal(t, "[sealed] [sealed] [sealed]", fmt.Sprintf("%v %s %+v", secret, secret, secret))
	assert.NotContains(t, fmt.Sprintf("%#v", secret), plain)
}
