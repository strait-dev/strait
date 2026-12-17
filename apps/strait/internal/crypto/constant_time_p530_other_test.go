package crypto

import (
	"crypto/subtle"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The handler of serve() verifies the signature of a call with VerifyRequestSignature. Every comparison of a
// signature goes through the timing-safe primitive, and a near miss at any byte is refused (DISP-148).
//
//nolint:paralleltest // It swaps the comparison primitive, so no parallel test may read it meanwhile.
func TestVerifyRequestSignatureComparesInConstantTime_DISP148(t *testing.T) {
	var calls int
	original := constantTimeCompare
	constantTimeCompare = func(a, b []byte) int {
		calls++
		return subtle.ConstantTimeCompare(a, b)
	}
	t.Cleanup(func() { constantTimeCompare = original })

	secret := []byte("whsec_disp148_0123456789abcdef0123456789")
	secrets := SigningSecrets{Current: NewSecret(secret)}
	now := unixTime(1_800_000_000)
	timestamp := strconv.FormatInt(now.Unix(), 10)
	body := []byte(`{"run_id":"run_1"}`)
	good := SignRequest(secret, timestamp, "run_1", body)

	require.NoError(t, VerifyRequestSignature(secrets, timestamp, "run_1", body, good, now))
	assert.Equal(t, 1, calls, "an accepted signature is compared once, by the primitive")

	// A header that differs at the first, a middle and the last byte of the signature is refused after the same single
	// comparison, so the time does not say how many bytes matched.
	prefix := strings.Index(good, "v1=") + len("v1=")
	for _, at := range []int{prefix, prefix + 20, len(good) - 1} {
		near := []byte(good)
		if near[at] == 'a' {
			near[at] = 'b'
		} else {
			near[at] = 'a'
		}
		calls = 0
		require.Error(t, VerifyRequestSignature(secrets, timestamp, "run_1", body, string(near), now), "byte %d", at)
		assert.Equal(t, 1, calls, "a near miss at byte %d goes through the same comparison", at)
	}
}
