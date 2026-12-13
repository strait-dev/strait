package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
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
	sharedAudience := sessions("https://dashboard.test/jwks", "https://dashboard.test", "api")
	sharedAudience.OIDCAudience = "api"

	for name, tc := range map[string]struct {
		cfg      Config
		accepted bool
	}{
		"nothing configured":     {Config{}, true},
		"sessions over https":    {sessions("https://dashboard.test/jwks", "i", "a"), true},
		"sessions on localhost":  {sessions("http://localhost:3000/jwks", "i", "a"), true},
		"sessions on loopback":   {sessions("http://127.0.0.1:3000/jwks", "i", "a"), true},
		"oidc with a key set":    {oidc("https://issuer/jwks", ""), true},
		"oidc with a static key": {oidc("", "pem"), true},

		"plain http inside a cluster":        {sessions("http://app:3000/jwks", "i", "a"), false},
		"plain http to a public host":        {sessions("http://dashboard.test/jwks", "i", "a"), false},
		"plain http to a public address":     {sessions("http://203.0.113.9/jwks", "i", "a"), false},
		"credentials in the URL":             {sessions("https://u:p@dashboard.test/jwks", "i", "a"), false},
		"sessions half configured":           {sessions("https://dashboard.test/jwks", "", ""), false},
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
