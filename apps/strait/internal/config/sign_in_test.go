package config

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A sign-in setup that could admit the wrong caller stops the server at boot.
func TestValidateSignInConfig(t *testing.T) {
	t.Parallel()
	sessions := func(jwks, issuer, audience string) Config {
		return Config{SessionJWKSURL: jwks, SessionIssuer: issuer, SessionAudience: audience}
	}
	oidc := func(jwks, pem string) Config {
		return Config{OIDCEnabled: true, OIDCIssuer: "https://issuer", OIDCAudience: "api", OIDCJWKSURL: jwks, OIDCPublicKeyPEM: pem}
	}
	der, err := x509.MarshalPKIXPublicKey(ed25519.PublicKey(make([]byte, ed25519.PublicKeySize)))
	require.NoError(t, err)
	publicKey := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
	sessionKey := func(jwks, pem, issuer, audience string) Config {
		cfg := sessions(jwks, issuer, audience)
		cfg.SessionPublicKeyPEM = pem
		return cfg
	}
	sharedAudience := sessions("https://dashboard.test/jwks", "https://dashboard.test", "api")
	sharedAudience.OIDCAudience = "api"

	for name, tc := range map[string]struct {
		cfg      Config
		accepted bool
	}{
		"nothing configured":                       {Config{}, true},
		"sessions over https":                      {sessions("https://dashboard.test/jwks", "i", "a"), true},
		"sessions on localhost":                    {sessions("http://localhost:3000/jwks", "i", "a"), true},
		"sessions on loopback":                     {sessions("http://127.0.0.1:3000/jwks", "i", "a"), true},
		"sessions with the public key":             {sessionKey("", publicKey, "i", "a"), true},
		"sessions with the public key on one line": {sessionKey("", strings.ReplaceAll(publicKey, "\n", `\n`), "i", "a"), true},
		"oidc with a key set":                      {oidc("https://issuer/jwks", ""), true},
		"oidc with a static key":                   {oidc("", "pem"), true},

		"plain http inside a cluster":        {sessions("http://app:3000/jwks", "i", "a"), false},
		"plain http to a public host":        {sessions("http://dashboard.test/jwks", "i", "a"), false},
		"plain http to a public address":     {sessions("http://203.0.113.9/jwks", "i", "a"), false},
		"credentials in the URL":             {sessions("https://u:p@dashboard.test/jwks", "i", "a"), false},
		"sessions half configured":           {sessions("https://dashboard.test/jwks", "", ""), false},
		"sessions with both kinds of key":    {sessionKey("https://dashboard.test/jwks", publicKey, "i", "a"), false},
		"sessions with no key":               {sessionKey("", "", "i", "a"), false},
		"a session key and nothing else":     {sessionKey("", publicKey, "", ""), false},
		"a session key that is none":         {sessionKey("", "not a key", "i", "a"), false},
		"session audience of OAuth tokens":   {sharedAudience, false},
		"oidc with both kinds of key":        {oidc("https://issuer/jwks", "pem"), false},
		"oidc with no key":                   {oidc("", ""), false},
		"oidc key set over public http":      {oidc("http://issuer.test/jwks", ""), false},
		"oidc key set with another protocol": {oidc("file:///etc/keys", ""), false},
	} {
		err := validateSignInConfig(&tc.cfg)

		if tc.accepted {
			assert.NoError(t, err, name)
		} else {
			assert.Error(t, err, name)
		}
	}
}
