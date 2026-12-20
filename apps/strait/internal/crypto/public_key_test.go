package crypto

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParsePublicKeyPEM(t *testing.T) {
	t.Parallel()
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	p256, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	p384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	require.NoError(t, err)
	ed, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	encode := func(key crypto.PublicKey) string {
		der, err := x509.MarshalPKIXPublicKey(key)
		require.NoError(t, err)
		return string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
	}

	for name, key := range map[string]crypto.PublicKey{"rsa": &rsaKey.PublicKey, "p-256": &p256.PublicKey, "ed25519": ed} {
		got, err := ParsePublicKeyPEM("\n" + encode(key) + "\n")
		require.NoError(t, err, name)
		assert.Equal(t, key, got, name)
	}

	privateDER, err := x509.MarshalPKCS8PrivateKey(private)
	require.NoError(t, err)
	for name, text := range map[string]string{
		"nothing":            "",
		"no PEM":             "key",
		"a private key":      string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateDER})),
		"another curve":      encode(&p384.PublicKey),
		"a body that is not": string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: []byte("x")})),
	} {
		_, err := ParsePublicKeyPEM(text)
		assert.Error(t, err, name)
	}
}
