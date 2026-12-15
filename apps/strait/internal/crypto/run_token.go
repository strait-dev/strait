package crypto

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"strait/internal/domain"
)

// RunTokenClaims is what a run token says: the run (the subject), the attempt,
// and the claim of that attempt the holder was handed. A worker task's token also
// names its assignment.
type RunTokenClaims struct {
	jwt.RegisteredClaims

	Attempt int `json:"attempt,omitempty"`
	// Claim is the claim generation of the run when it was handed out. A run
	// that moved on carries a higher one, which is how a late holder is refused.
	Claim        int64  `json:"claim,omitempty"`
	AssignmentID string `json:"assignment_id,omitempty"`
	// Workflow marks the token of a workflow call. The token of a call is signed with the same key and issuer
	// as a job's run token, so the SDK plane reads this claim to keep a call token to the routes of the
	// workflow protocol.
	Workflow bool `json:"wf,omitempty"`
}

// SignRunToken signs claims as a run token that stops working at expiresAt. The
// issuer and the issue time are set here.
func SignRunToken(key string, claims RunTokenClaims, expiresAt time.Time) (string, error) {
	if key == "" {
		return "", ErrMissingSecret
	}
	claims.Issuer = domain.RunTokenIssuer
	claims.IssuedAt = jwt.NewNumericDate(time.Now())
	claims.ExpiresAt = jwt.NewNumericDate(expiresAt)
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(key))
	if err != nil {
		return "", fmt.Errorf("sign run token: %w", err)
	}
	return signed, nil
}

// ParseRunToken checks the signature, issuer and expiry of a run token. A token
// with no expiry is refused. What the claims say still has to be checked against
// the run.
func ParseRunToken(key, token string, now func() time.Time) (*RunTokenClaims, error) {
	if key == "" {
		return nil, ErrMissingSecret
	}
	claims := &RunTokenClaims{}
	parsed, err := jwt.ParseWithClaims(token, claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return []byte(key), nil
	}, jwt.WithExpirationRequired(), jwt.WithIssuer(domain.RunTokenIssuer), jwt.WithTimeFunc(now))
	if err != nil {
		return nil, fmt.Errorf("parse run token: %w", err)
	}
	if !parsed.Valid {
		return nil, errors.New("parse run token: invalid token")
	}
	return claims, nil
}
