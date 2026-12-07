package dispatch

import (
	"time"

	"strait/internal/domain"

	"github.com/golang-jwt/jwt/v5"
)

// newRunToken signs the token the endpoint uses to call back for one attempt of
// one run. Without a key there is no token, and without a token there is no
// call.
func newRunToken(key, runID string, attempt int, expiresAt time.Time) (string, error) {
	if key == "" {
		return "", &SetupError{Permanent: true, Err: ErrNoRunTokenKey}
	}
	claims := struct {
		Attempt int `json:"attempt,omitempty"`
		jwt.RegisteredClaims
	}{
		Attempt: attempt,
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    domain.RunTokenIssuer,
			Subject:   runID,
			ExpiresAt: jwt.NewNumericDate(expiresAt),
			IssuedAt:  jwt.NewNumericDate(time.Now()),
		},
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(key))
	if err != nil {
		return "", &SetupError{Permanent: true, Err: err}
	}
	return signed, nil
}
