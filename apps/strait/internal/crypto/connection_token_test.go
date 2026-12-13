package crypto

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const connectionTokenTestKey = "connection-token-unit-test-key-000000001"

func TestConnectionToken(t *testing.T) {
	t.Parallel()
	now := time.Now().Truncate(time.Second)
	claims := ConnectionTokenClaims{ProjectID: "project-1", EnvironmentID: "env-1", WorkerID: "worker \"1\" <a>", APIKeyID: "key-1"}
	sign := func(t *testing.T, key string) string {
		t.Helper()
		token, err := SignConnectionToken(key, claims, now, now.Add(5*time.Minute))
		require.NoError(t, err)
		return token
	}
	// forge signs any claims with the real key, as a token of another kind would be.
	forge := func(t *testing.T, method jwt.SigningMethod, key any, change func(jwt.MapClaims)) string {
		t.Helper()
		raw := jwt.MapClaims{
			"iss": connectionTokenIssuer, "aud": connectionTokenAudience, "exp": now.Add(time.Minute).Unix(),
			"pid": "project-1", "wid": "worker-1", "kid": "key-1",
		}
		change(raw)
		token, err := jwt.NewWithClaims(method, raw).SignedString(key)
		require.NoError(t, err)
		return token
	}

	t.Run("WRK-011 a token holds its stream until the second it ends", func(t *testing.T) {
		t.Parallel()
		token := sign(t, connectionTokenTestKey)
		for _, at := range []time.Time{now, now.Add(5*time.Minute - time.Second)} {
			got, err := ParseConnectionToken(connectionTokenTestKey, token, at)
			require.NoError(t, err)
			assert.Equal(t, claims, got)
		}
		_, err := ParseConnectionToken(connectionTokenTestKey, token, now.Add(5*time.Minute))
		require.ErrorIs(t, err, ErrConnectionToken)
	})

	t.Run("WRK-013 a token that is not exactly ours is refused without saying why", func(t *testing.T) {
		t.Parallel()
		good := sign(t, connectionTokenTestKey)
		parts := strings.Split(good, ".")
		otherPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"strait:worker-connection","aud":["strait:worker-stream"],"exp":99999999999,"pid":"project-2","wid":"w","kid":"k"}`))
		same := func(jwt.MapClaims) {}
		for name, token := range map[string]string{
			"empty":                 "",
			"garbage":               "not.a.token",
			"another key":           sign(t, "another-key-another-key-another-key-0001"),
			"changed claims":        parts[0] + "." + otherPayload + "." + parts[2],
			"no signature":          parts[0] + "." + parts[1] + ".",
			"alg none":              forge(t, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, same),
			"another HMAC":          forge(t, jwt.SigningMethodHS512, []byte(connectionTokenTestKey), same),
			"another issuer":        forge(t, jwt.SigningMethodHS256, []byte(connectionTokenTestKey), func(c jwt.MapClaims) { c["iss"] = "strait:run-token" }),
			"another audience":      forge(t, jwt.SigningMethodHS256, []byte(connectionTokenTestKey), func(c jwt.MapClaims) { c["aud"] = "strait:sse" }),
			"no audience":           forge(t, jwt.SigningMethodHS256, []byte(connectionTokenTestKey), func(c jwt.MapClaims) { delete(c, "aud") }),
			"no expiry":             forge(t, jwt.SigningMethodHS256, []byte(connectionTokenTestKey), func(c jwt.MapClaims) { delete(c, "exp") }),
			"a run token":           mustRunToken(t, connectionTokenTestKey, now),
			"longer than any token": strings.Repeat("a", 1<<20),
		} {
			_, err := ParseConnectionToken(connectionTokenTestKey, token, now)
			require.ErrorIs(t, err, ErrConnectionToken, name)
			assert.Equal(t, ErrConnectionToken.Error(), err.Error(), name)
		}
	})

	t.Run("WRK-013 a connection token is not a run token", func(t *testing.T) {
		t.Parallel()
		_, err := ParseRunToken(connectionTokenTestKey, sign(t, connectionTokenTestKey), func() time.Time { return now })
		require.Error(t, err)
	})

	t.Run("WRK-011 without a signing key no token is issued or accepted", func(t *testing.T) {
		t.Parallel()
		_, err := SignConnectionToken("", claims, now, now.Add(time.Minute))
		require.ErrorIs(t, err, ErrMissingSecret)
		_, err = ParseConnectionToken("", forge(t, jwt.SigningMethodHS256, []byte(""), func(jwt.MapClaims) {}), now)
		require.ErrorIs(t, err, ErrMissingSecret)
	})
}

func mustRunToken(t *testing.T, key string, now time.Time) string {
	t.Helper()
	token, err := SignRunToken(key, RunTokenClaims{Subject: "run-1"}, now.Add(time.Hour))
	require.NoError(t, err)
	return token
}
