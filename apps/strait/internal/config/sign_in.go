package config

import (
	"net"
	"net/url"
	"strings"

	"strait/internal/domain"
)

// SessionsEnabled reports whether the dashboard's session tokens are accepted.
func (c Config) SessionsEnabled() bool {
	return c.SessionJWKSURL != ""
}

// validateSignInConfig checks how people and machines sign in.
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

	if cfg.SessionJWKSURL == "" && cfg.SessionIssuer == "" && cfg.SessionAudience == "" {
		return nil
	}
	if cfg.SessionJWKSURL == "" || cfg.SessionIssuer == "" || cfg.SessionAudience == "" {
		return &domain.ConfigError{Field: "SESSION_JWKS_URL", Message: "SESSION_JWKS_URL, SESSION_ISSUER, and SESSION_AUDIENCE are set together"}
	}
	if !trustedKeySetURL(cfg.SessionJWKSURL) {
		return &domain.ConfigError{Field: "SESSION_JWKS_URL", Message: keySetURLRule}
	}
	// The audience is what keeps an OAuth access token from passing as a
	// session.
	if cfg.SessionAudience == cfg.OIDCAudience {
		return &domain.ConfigError{Field: "SESSION_AUDIENCE", Message: "must differ from OIDC_AUDIENCE"}
	}
	return nil
}

const keySetURLRule = "must be an https URL, or http to a loopback address or a host name without a dot"

// trustedKeySetURL accepts a key set whose answer cannot be rewritten on the
// public network: whoever controls the answer can sign anyone in. A host name
// without a dot resolves only on a private network.
func trustedKeySetURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil {
		return false
	}
	switch u.Scheme {
	case "https":
		return true
	case "http":
		host := u.Hostname()
		if ip := net.ParseIP(host); ip != nil {
			return ip.IsLoopback()
		}
		return host == "localhost" || !strings.Contains(host, ".")
	default:
		return false
	}
}
