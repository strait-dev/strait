package crypto

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// The issuer keeps a connection token from passing as a run token or an SSE
// token, which are signed with the same key and check only their issuer.
const (
	connectionTokenIssuer   = "strait:worker-connection"
	connectionTokenAudience = "strait:worker-stream"
)

// ErrConnectionToken means a text is not a connection token that is valid now. It
// does not say why, and it never holds the token.
var ErrConnectionToken = errors.New("connection token is not valid")

// ConnectionTokenClaims is the stream a connection token belongs to.
type ConnectionTokenClaims struct {
	ProjectID string `json:"pid"`
	// EnvironmentID is empty for a key of the whole project.
	EnvironmentID string `json:"eid,omitempty"`
	WorkerID      string `json:"wid"`
	APIKeyID      string `json:"kid"`
}

type connectionTokenJWT struct {
	jwt.RegisteredClaims
	ConnectionTokenClaims
}

// SignConnectionToken signs a token for the stream in claims that stops working at
// expiresAt, to the second.
func SignConnectionToken(key string, claims ConnectionTokenClaims, issuedAt, expiresAt time.Time) (string, error) {
	if key == "" {
		return "", ErrMissingSecret
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, connectionTokenJWT{
		ConnectionTokenClaims: claims,
		Issuer:                connectionTokenIssuer,
		Audience:              jwt.ClaimStrings{connectionTokenAudience},
		IssuedAt:              jwt.NewNumericDate(issuedAt),
		ExpiresAt:             jwt.NewNumericDate(expiresAt),
	}).SignedString([]byte(key))
	if err != nil {
		return "", fmt.Errorf("sign connection token: %w", err)
	}
	return signed, nil
}

// ParseConnectionToken checks the signature, issuer, audience and expiry of a
// connection token. The caller compares the claims with its stream, and still has
// to check the API key: a token says only that the key was active when it was issued.
func ParseConnectionToken(key, token string, now time.Time) (ConnectionTokenClaims, error) {
	if key == "" {
		return ConnectionTokenClaims{}, ErrMissingSecret
	}
	var claims connectionTokenJWT
	_, err := jwt.ParseWithClaims(token, &claims,
		func(*jwt.Token) (any, error) { return []byte(key), nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(connectionTokenIssuer),
		jwt.WithAudience(connectionTokenAudience),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(func() time.Time { return now }),
	)
	if err != nil {
		return ConnectionTokenClaims{}, ErrConnectionToken
	}
	return claims.ConnectionTokenClaims, nil
}
