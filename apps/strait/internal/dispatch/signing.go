package dispatch

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"strait/internal/domain"

	"github.com/golang-jwt/jwt/v5"
)

var hmacSeparator = []byte(".")

// SignHTTPDispatch returns the HMAC-SHA256 hex signature for an HTTP
// dispatch. Format: `v1=<hex>`. Timestamp is unix seconds as decimal
// string. The signature covers `<timestamp>.<body>`.
func SignHTTPDispatch(secret string, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write(hmacSeparator)
	mac.Write(body)

	var sum [sha256.Size]byte
	digest := mac.Sum(sum[:0])
	var out [len("v1=") + sha256.Size*2]byte
	copy(out[:], "v1=")
	hex.Encode(out[len("v1="):], digest)
	return string(out[:])
}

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
