package crypto

import (
	"crypto/subtle"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests that swap constantTimeCompare are not parallel: a parallel test
// only resumes after every serial test has finished, so the spy is never
// replaced while another test reads it.

func TestConstantTimeEqual(t *testing.T) { //nolint:tparallel // The first subtest swaps the comparison primitive.
	t.Run("CRY-021 every comparison goes through the platform timing-safe primitive", func(t *testing.T) { //nolint:paralleltest // It swaps the comparison primitive.
		var calls int
		orig := constantTimeCompare
		constantTimeCompare = func(a, b []byte) int {
			calls++
			return subtle.ConstantTimeCompare(a, b)
		}
		t.Cleanup(func() { constantTimeCompare = orig })

		secret := "internal-secret-value-0123456789"
		firstByteDiffers := "Xnternal-secret-value-0123456789"
		lastByteDiffers := "internal-secret-value-012345678X"

		assert.True(t, ConstantTimeEqualString(secret, secret))
		assert.False(t, ConstantTimeEqualString(secret, firstByteDiffers))
		assert.False(t, ConstantTimeEqualString(secret, lastByteDiffers))
		assert.Equal(t, 3, calls, "each comparison must call the primitive exactly once")

		// The signature check uses it too.
		before := calls
		secrets := SigningSecrets{Current: NewSecret([]byte("s"))}
		_ = VerifyWebhookSignature(secrets, "1800000000", []byte("b"), testV1Header([]byte("s"), "1800000000", []byte("b")), unixTime(1_800_000_000))
		assert.Greater(t, calls, before, "signature comparison must use the primitive")
	})

	t.Run("CRY-022 inputs of different length are unequal and do not panic", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct{ a, b string }{
			{"", "a"},
			{"a", ""},
			{strings.Repeat("a", 31), strings.Repeat("a", 32)},
			{strings.Repeat("a", 32), strings.Repeat("a", 31)},
			{"a", "ab"},
		} {
			assert.False(t, ConstantTimeEqualString(tc.a, tc.b), "len %d vs %d", len(tc.a), len(tc.b))
		}
		assert.False(t, ConstantTimeEqual(nil, []byte("a")))
	})

	t.Run("CRY-023 an empty expected secret never matches an empty given value", func(t *testing.T) {
		t.Parallel()
		assert.False(t, ConstantTimeEqual(nil, nil))
		assert.False(t, ConstantTimeEqual([]byte{}, []byte{}))
		assert.False(t, ConstantTimeEqualString("", ""))
		// The raw primitive says equal; that is the case this function closes.
		require.Equal(t, 1, subtle.ConstantTimeCompare([]byte{}, []byte{}))
	})

	t.Run("CRY-024 multi-byte and very long inputs compare by bytes", func(t *testing.T) {
		t.Parallel()
		uni := "pässwörd-日本語-🔑"
		assert.True(t, ConstantTimeEqualString(uni, uni))
		assert.False(t, ConstantTimeEqualString(uni, "passwörd-日本語-🔑"))
		long := strings.Repeat("日", 10_000)
		assert.True(t, ConstantTimeEqualString(long, strings.Repeat("日", 10_000)))
		assert.False(t, ConstantTimeEqualString(long, strings.Repeat("日", 9_999)+"本"))
		// Same character, different encodings (composed vs decomposed) are different bytes.
		assert.False(t, ConstantTimeEqualString("é", "é"))
	})
}
