package api

import (
	"context"
	"crypto/rsa"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"strait/internal/access"
	"strait/internal/config"
	"strait/internal/domain"
)

type oidcClaims struct {
	jwt.RegisteredClaims

	Email string `json:"email,omitempty"`
	Name  string `json:"name,omitempty"`
	// Scope is nil when the token has no scope claim, which an empty claim is not.
	Scope *string `json:"scope,omitempty"`
}

// Scopes returns the parsed scope claim as a string slice, filtered to only
// recognized Strait API scopes. Unrecognized scopes (typos, OIDC-only scopes
// like "openid", or injected values) are silently dropped. Returns nil only
// when the scope claim is absent. If a token supplied scopes but every scope is
// stripped, the empty non-nil slice is an explicit deny-all upper bound.
func (c *oidcClaims) Scopes() []string {
	if c.Scope == nil {
		return nil
	}
	raw := strings.Split(*c.Scope, " ")
	var valid []string
	for _, s := range raw {
		// Accept recognized Strait API scopes but exclude privileged
		// scopes that must not be obtainable via OAuth tokens:
		// - wildcard (*): grants unrestricted access (internal API keys only)
		// - api-keys:manage: allows creating/revoking API keys
		// - rbac:manage: allows changing role assignments
		if s == domain.ScopeAll || s == domain.ScopeAPIKeysManage || s == domain.ScopeRBACManage {
			continue
		}
		if domain.ValidScopes[s] {
			valid = append(valid, s)
		}
	}
	if len(valid) == 0 {
		return []string{}
	}
	return valid
}

// oidcRawClaims reads every claim of a token whose signature verifyContext has
// already checked.
func oidcRawClaims(token string) (map[string]any, error) {
	claims := jwt.MapClaims{}
	if _, _, err := jwt.NewParser().ParseUnverified(token, claims); err != nil {
		return nil, fmt.Errorf("read token claims: %w", err)
	}
	return claims, nil
}

type oidcVerifier struct {
	enabled   bool
	issuer    string
	audience  string
	publicKey *rsa.PublicKey
	// keys, when set, replaces publicKey and follows the issuer's rotation.
	keys *access.KeySet
}

const (
	minOIDCKeyBits  = 2048
	oidcClockLeeway = 30 * time.Second
)

func newOIDCVerifier(cfg *config.Config) (*oidcVerifier, error) {
	v := &oidcVerifier{
		enabled:  cfg.OIDCEnabled,
		issuer:   cfg.OIDCIssuer,
		audience: cfg.OIDCAudience,
	}
	if !v.enabled {
		return v, nil
	}

	if cfg.OIDCJWKSURL != "" {
		v.keys = access.NewKeySet(cfg.OIDCJWKSURL, newKeySetClient(), nil)
		return v, nil
	}

	pem := strings.TrimSpace(cfg.OIDCPublicKeyPEM)
	if pem == "" {
		return nil, errors.New("OIDC_PUBLIC_KEY_PEM is required when OIDC is enabled")
	}
	pk, err := jwt.ParseRSAPublicKeyFromPEM([]byte(pem))
	if err != nil {
		return nil, fmt.Errorf("parse oidc public key: %w", err)
	}
	if pk.N.BitLen() < minOIDCKeyBits {
		return nil, errors.New("oidc public key must be at least 2048 bits")
	}
	v.publicKey = pk
	return v, nil
}

// close waits for a running fetch of the signing keys.
func (v *oidcVerifier) close() {
	if v != nil && v.keys != nil {
		v.keys.Close()
	}
}

// verifyContext checks a bearer token. Keys that cannot be fetched are
// access.ErrUnavailable; every other error is a token to refuse.
func (v *oidcVerifier) verifyContext(ctx context.Context, token string) (*oidcClaims, error) {
	if !v.enabled {
		return nil, errors.New("oidc verifier disabled")
	}
	claims := &oidcClaims{}
	_, err := jwt.ParseWithClaims(token, claims, func(t *jwt.Token) (any, error) {
		if v.keys != nil {
			kid, ok := t.Header["kid"].(string)
			if !ok || kid == "" {
				return nil, errors.New("token names no key")
			}
			// The key's type must match the algorithm, so no symmetric
			// method can use a published key.
			switch t.Method.(type) {
			case *jwt.SigningMethodRSA, *jwt.SigningMethodECDSA, *jwt.SigningMethodEd25519:
				return v.keys.Key(ctx, kid)
			default:
				return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
			}
		}
		if _, ok := t.Method.(*jwt.SigningMethodRSA); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return v.publicKey, nil
	},
		jwt.WithIssuer(v.issuer),
		jwt.WithAudience(v.audience),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(oidcClockLeeway),
	)
	if err != nil {
		return nil, err
	}
	if claims.Subject == "" {
		return nil, errors.New("token subject is required")
	}
	return claims, nil
}
