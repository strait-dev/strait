package crypto_test

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
)

const runTokenTestKey = "0123456789abcdef0123456789abcdef"

func TestRunToken(t *testing.T) {
	t.Parallel()
	claims := crypto.RunTokenClaims{
		Attempt: 2, Claim: 9, AssignmentID: "task-1",
		Subject: "run-1",
	}

	t.Run("ACC-084 the claims signed are the claims read", func(t *testing.T) {
		t.Parallel()
		token, err := crypto.SignRunToken(runTokenTestKey, claims, time.Now().Add(time.Hour))
		require.NoError(t, err)

		got, err := crypto.ParseRunToken(runTokenTestKey, token, time.Now)

		require.NoError(t, err)
		assert.Equal(t, "run-1", got.Subject)
		assert.Equal(t, 2, got.Attempt)
		assert.EqualValues(t, 9, got.Claim)
		assert.Equal(t, "task-1", got.AssignmentID)
		assert.Equal(t, domain.RunTokenIssuer, got.Issuer)
	})

	t.Run("ACC-086 an expired token is refused", func(t *testing.T) {
		t.Parallel()
		token, err := crypto.SignRunToken(runTokenTestKey, claims, time.Now().Add(time.Minute))
		require.NoError(t, err)

		_, err = crypto.ParseRunToken(runTokenTestKey, token, func() time.Time { return time.Now().Add(time.Hour) })

		require.ErrorIs(t, err, jwt.ErrTokenExpired)
	})

	t.Run("ACC-085 another key, another issuer, or no key at all is refused", func(t *testing.T) {
		t.Parallel()
		token, err := crypto.SignRunToken(runTokenTestKey, claims, time.Now().Add(time.Hour))
		require.NoError(t, err)

		_, err = crypto.ParseRunToken("another-key-another-key-another-k", token, time.Now)
		require.ErrorIs(t, err, jwt.ErrTokenSignatureInvalid)

		foreign, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
			Issuer: "strait:sse-token", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		}).SignedString([]byte(runTokenTestKey))
		require.NoError(t, err)
		_, err = crypto.ParseRunToken(runTokenTestKey, foreign, time.Now)
		require.ErrorIs(t, err, jwt.ErrTokenInvalidIssuer)

		_, err = crypto.SignRunToken("", claims, time.Now().Add(time.Hour))
		require.ErrorIs(t, err, crypto.ErrMissingSecret)
		_, err = crypto.ParseRunToken("", token, time.Now)
		require.ErrorIs(t, err, crypto.ErrMissingSecret)
	})

	t.Run("a run token is signed with HS256 and has an expiry", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		current := func() time.Time { return now }

		otherMAC, err := jwt.NewWithClaims(jwt.SigningMethodHS512, jwt.RegisteredClaims{
			Issuer: domain.RunTokenIssuer, Subject: "run-1", ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour)),
		}).SignedString([]byte(runTokenTestKey))
		require.NoError(t, err)
		_, err = crypto.ParseRunToken(runTokenTestKey, otherMAC, current)
		require.ErrorIs(t, err, jwt.ErrTokenSignatureInvalid)

		noExpiry, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"iss": domain.RunTokenIssuer, "sub": "run-1",
		}).SignedString([]byte(runTokenTestKey))
		require.NoError(t, err)
		_, err = crypto.ParseRunToken(runTokenTestKey, noExpiry, current)
		require.ErrorIs(t, err, jwt.ErrTokenRequiredClaimMissing)
	})
}

func TestRunTokenSpecialCharactersAndOptionalClaims(t *testing.T) {
	t.Parallel()
	claims := crypto.RunTokenClaims{
		Subject: "run-é<&>", ID: "token-id", Audience: jwt.ClaimStrings{"strait:sdk"},
		Attempt: 3, Claim: 7, AssignmentID: `task-"quoted"\path`,
	}
	expires := time.Now().Add(time.Hour).Truncate(time.Second)
	token, err := crypto.SignRunToken(runTokenTestKey, claims, expires)
	require.NoError(t, err)

	got, err := crypto.ParseRunToken(runTokenTestKey, token, time.Now)
	require.NoError(t, err)
	assert.Equal(t, claims.Subject, got.Subject)
	assert.Equal(t, claims.Attempt, got.Attempt)
	assert.Equal(t, claims.Claim, got.Claim)
	assert.Equal(t, claims.AssignmentID, got.AssignmentID)
	assert.Equal(t, claims.ID, got.ID)
	assert.Equal(t, claims.Audience, got.Audience)
	require.NotNil(t, got.ExpiresAt)
	assert.Equal(t, expires.Unix(), got.ExpiresAt.Unix())
	require.NotNil(t, got.IssuedAt)
}

// The workflow claim keeps a call token to the routes of the workflow protocol, so the codec must carry it both
// ways: from SignRunToken and from a token golang-jwt signed, as workflows.SignCallToken does.
func TestRunTokenWorkflowClaim(t *testing.T) {
	t.Parallel()
	expires := time.Now().Add(time.Hour).Truncate(time.Second)

	t.Run("signed here", func(t *testing.T) {
		t.Parallel()
		for _, workflow := range []bool{false, true} {
			token, err := crypto.SignRunToken(runTokenTestKey, crypto.RunTokenClaims{
				RegisteredClaims: jwt.RegisteredClaims{Subject: "run-1"}, Claim: 1, Workflow: workflow,
			}, expires)
			require.NoError(t, err)
			got, err := crypto.ParseRunToken(runTokenTestKey, token, time.Now)
			require.NoError(t, err)
			assert.Equal(t, workflow, got.Workflow)
		}
	})

	sign := func(t *testing.T, wf any) string {
		t.Helper()
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"iss": domain.RunTokenIssuer, "sub": "run-1", "exp": expires.Unix(), "claim": 1, "pid": "project-1", "wf": wf,
		}).SignedString([]byte(runTokenTestKey))
		require.NoError(t, err)
		return token
	}

	t.Run("signed by golang-jwt", func(t *testing.T) {
		t.Parallel()
		got, err := crypto.ParseRunToken(runTokenTestKey, sign(t, true), time.Now)
		require.NoError(t, err)
		assert.True(t, got.Workflow)
		assert.Equal(t, "run-1", got.Subject)
	})

	t.Run("not a boolean", func(t *testing.T) {
		t.Parallel()
		_, err := crypto.ParseRunToken(runTokenTestKey, sign(t, "true"), time.Now)
		require.ErrorIs(t, err, jwt.ErrTokenMalformed)
	})
}
