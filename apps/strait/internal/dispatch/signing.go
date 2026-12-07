package dispatch

import (
	"time"

	straitcrypto "strait/internal/crypto"

	"github.com/golang-jwt/jwt/v5"
)

// newRunToken signs the token the endpoint uses to call back for one claim of
// one attempt of one run. Without a key there is no token, and without a token
// there is no call.
func newRunToken(key string, opts Options, expiresAt time.Time) (string, error) {
	if key == "" {
		return "", &SetupError{Permanent: true, Err: ErrNoRunTokenKey}
	}
	signed, err := straitcrypto.SignRunToken(key, straitcrypto.RunTokenClaims{
		Attempt:          opts.Attempt,
		Claim:            opts.Claim,
		RegisteredClaims: jwt.RegisteredClaims{Subject: opts.RunID},
	}, expiresAt)
	if err != nil {
		return "", &SetupError{Permanent: true, Err: err}
	}
	return signed, nil
}
