package access_test

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
)

const (
	testIssuerName      = "https://dashboard.test"
	testSessionAudience = "strait-session"
)

// testIssuer signs tokens and publishes its keys as a JWK set.
type testIssuer struct {
	server *httptest.Server

	mu        sync.Mutex
	keys      map[string]*rsa.PrivateKey
	published []string
	fetches   int
	down      bool
}

func newTestIssuer(tb testing.TB) *testIssuer {
	tb.Helper()
	issuer := &testIssuer{keys: map[string]*rsa.PrivateKey{}}
	issuer.publish(tb, "key-1")
	issuer.server = httptest.NewServer(http.HandlerFunc(issuer.serve))
	tb.Cleanup(issuer.server.Close)
	return issuer
}

// publish makes kid the one published key, creating it if needed.
func (i *testIssuer) publish(tb testing.TB, kid string) {
	tb.Helper()
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.keys[kid] == nil {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(tb, err)
		i.keys[kid] = key
	}
	i.published = []string{kid}
}

func (i *testIssuer) setDown(down bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.down = down
}

func (i *testIssuer) fetched() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.fetches
}

func (i *testIssuer) serve(w http.ResponseWriter, _ *http.Request) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.fetches++
	if i.down {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	keys := make([]map[string]string, 0, len(i.published))
	for _, kid := range i.published {
		public := i.keys[kid].PublicKey
		keys = append(keys, map[string]string{
			"kty": "RSA",
			"use": "sig",
			"kid": kid,
			"n":   base64.RawURLEncoding.EncodeToString(public.N.Bytes()),
			"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(public.E)).Bytes()),
		})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"keys": keys}) //nolint:errchkjson // A failed write fails the fetch the test asserts on.
}

func (i *testIssuer) sign(tb testing.TB, kid string, claims jwt.MapClaims) string {
	tb.Helper()
	i.mu.Lock()
	defer i.mu.Unlock()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = kid
	signed, err := token.SignedString(i.keys[kid])
	require.NoError(tb, err)
	return signed
}

// sessionClaims is what the dashboard puts in a session token.
func sessionClaims(userID, sessionID string, issued time.Time) jwt.MapClaims {
	return jwt.MapClaims{
		"iss":       testIssuerName,
		"aud":       testSessionAudience,
		"sub":       userID,
		"sid":       sessionID,
		"token_use": "session",
		"iat":       issued.Unix(),
		"exp":       issued.Add(access.SessionTokenMaxLifetime).Unix(),
	}
}

func (i *testIssuer) keySet(now func() time.Time) *access.KeySet {
	return access.NewKeySet(i.server.URL, i.server.Client(), now)
}

func (i *testIssuer) verifier() access.SessionVerifier {
	return access.SessionVerifier{Keys: i.keySet(nil), Issuer: testIssuerName, Audience: testSessionAudience}
}
