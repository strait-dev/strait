package config

import (
	"net"
	"net/url"

	"strait/internal/crypto"
	"strait/internal/domain"
)

// SessionsEnabled reports whether the dashboard's session tokens are accepted.
//
//nolint:gocritic // a value receiver, as every Config method: a Config printed by value must still be redacted
func (c Config) SessionsEnabled() bool {
	return c.SessionJWKSURL != "" || c.SessionPublicKeyPEM != ""
}

// validateSignInConfig checks how people and machines sign in.
//
//nolint:cyclop,gocognit,gocyclo // one check per setting, the first failure is reported
func validateSignInConfig(cfg *Config) error {
	if cfg.OIDCEnabled {
		if cfg.OIDCIssuer == "" {
			return &domain.ConfigError{Field: "OIDC_ISSUER", Message: "is required when OIDC is enabled"}
		}
		if cfg.OIDCAudience == "" {
			return &domain.ConfigError{Field: "OIDC_AUDIENCE", Message: "is required when OIDC is enabled"}
		}
		if (cfg.OIDCPublicKeyPEM == "") == (cfg.OIDCJWKSURL == "") {
			return &domain.ConfigError{Field: "OIDC_JWKS_URL", Message: "set exactly one of OIDC_JWKS_URL and OIDC_PUBLIC_KEY_PEM when OIDC is enabled"}
		}
		if cfg.OIDCJWKSURL != "" && !trustedKeySetURL(cfg.OIDCJWKSURL) {
			return &domain.ConfigError{Field: "OIDC_JWKS_URL", Message: keySetURLRule}
		}
	}

	if !cfg.SessionsEnabled() && cfg.SessionIssuer == "" && cfg.SessionAudience == "" {
		return nil
	}
	if cfg.SessionIssuer == "" || cfg.SessionAudience == "" || (cfg.SessionPublicKeyPEM == "") == (cfg.SessionJWKSURL == "") {
		return &domain.ConfigError{
			Field:   "SESSION_JWKS_URL",
			Message: "SESSION_ISSUER and SESSION_AUDIENCE are set together, with exactly one of SESSION_JWKS_URL and SESSION_PUBLIC_KEY_PEM",
		}
	}
	if cfg.SessionPublicKeyPEM != "" {
		// A key that cannot be read would refuse every signed-in person.
		if _, err := crypto.ParsePublicKeyPEM(cfg.SessionPublicKeyPEM); err != nil {
			return &domain.ConfigError{Field: "SESSION_PUBLIC_KEY_PEM", Message: err.Error()}
		}
	}
	if cfg.SessionJWKSURL != "" && !trustedKeySetURL(cfg.SessionJWKSURL) {
		return &domain.ConfigError{Field: "SESSION_JWKS_URL", Message: keySetURLRule}
	}
	// The audience is what keeps an OAuth access token from passing as a
	// session.
	if cfg.SessionAudience == cfg.OIDCAudience {
		return &domain.ConfigError{Field: "SESSION_AUDIENCE", Message: "must differ from OIDC_AUDIENCE"}
	}
	return nil
}

const keySetURLRule = "must be an https URL, or http to a loopback address"

// trustedKeySetURL accepts a key set whose answer cannot be rewritten on a
// network: whoever controls the answer can sign anyone in.
func trustedKeySetURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil {
		return false
	}
	switch u.Scheme {
	case schemeHTTPS:
		return true
	case schemeHTTP:
		host := u.Hostname()
		if ip := net.ParseIP(host); ip != nil {
			return ip.IsLoopback()
		}
		return host == "localhost"
	default:
		return false
	}
}
