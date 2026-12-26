package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
)

func TestInboundSchemes(t *testing.T) {
	t.Parallel()

	secret := "whsec_inbound"
	body := []byte(`{"event":"push"}`)
	bodySig := computeHMACSHA256(secret, body)
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	stripeSig := computeHMACSHA256(secret, append([]byte(ts+"."), body...))

	t.Run("CRY-037 the three schemes verify", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, ValidateSignature("hmac-sha256", secret, body, "sha256="+bodySig))
		require.NoError(t, ValidateSignature("github-sha256", secret, body, "sha256="+bodySig))
		require.NoError(t, ValidateSignature("stripe-v1", secret, body, fmt.Sprintf("t=%s,v1=%s", ts, stripeSig)))
	})

	t.Run("CRY-037 an unknown algorithm gives UnsupportedAlgorithm", func(t *testing.T) {
		t.Parallel()
		for _, algorithm := range []string{"rsa-sha512", "", "HMAC-SHA256", "sha1"} {
			err := ValidateSignature(algorithm, secret, body, "sha256="+bodySig)
			require.ErrorIs(t, err, straitcrypto.ErrUnsupportedAlgorithm, "algorithm %q", algorithm)
		}
	})

	t.Run("CRY-017 upper-case hex and an unknown version prefix fail closed", func(t *testing.T) {
		t.Parallel()
		require.Error(t, ValidateSignature("hmac-sha256", secret, body, "sha256="+strings.ToUpper(bodySig)))
		require.Error(t, ValidateSignature("stripe-v1", secret, body, fmt.Sprintf("t=%s,v1=%s", ts, strings.ToUpper(stripeSig))))
		for _, header := range []string{"v2=" + bodySig, "sha1=" + bodySig, "v1=" + bodySig, bodySig} {
			require.Error(t, ValidateSignature("hmac-sha256", secret, body, header), header)
		}
		// A stripe header with only an unknown version carries no usable signature.
		require.Error(t, ValidateSignature("stripe-v1", secret, body, fmt.Sprintf("t=%s,v0=%s", ts, stripeSig)))
	})

	t.Run("CRY-020 an empty secret never verifies, even for a signature made with it", func(t *testing.T) {
		t.Parallel()
		forged := computeHMACSHA256("", body)
		for _, algorithm := range []string{"hmac-sha256", "github-sha256"} {
			err := ValidateSignature(algorithm, "", body, "sha256="+forged)
			require.ErrorIs(t, err, straitcrypto.ErrMissingSecret, algorithm)
		}
		forgedStripe := computeHMACSHA256("", append([]byte(ts+"."), body...))
		err := ValidateSignature("stripe-v1", "", body, fmt.Sprintf("t=%s,v1=%s", ts, forgedStripe))
		require.ErrorIs(t, err, straitcrypto.ErrMissingSecret)
	})
}

func TestDerivedKeys(t *testing.T) {
	t.Parallel()

	secret := []byte("whsec_derived")

	t.Run("CRY-032 the key has a fixed prefix and length and is bound to the secret", func(t *testing.T) {
		t.Parallel()
		for _, id := range []string{"a", "whd-1", strings.Repeat("x", 4096)} {
			replay := ComputeReplayKey(secret, id)
			assert.True(t, strings.HasPrefix(replay, replayKeyPrefix), id)
			assert.Len(t, replay, len(replayKeyPrefix)+replayKeyHexLen)

			idem := ComputeIdempotencyKey(secret, id, 1)
			assert.True(t, strings.HasPrefix(idem, idempotencyKeyPrefix), id)
			assert.Len(t, idem, len(idempotencyKeyPrefix)+replayKeyHexLen)
		}

		mac := hmac.New(sha256.New, secret)
		mac.Write([]byte("whd-1"))
		assert.Equal(t, replayKeyPrefix+hex.EncodeToString(mac.Sum(nil))[:replayKeyHexLen], ComputeReplayKey(secret, "whd-1"),
			"a receiver holding the secret can recompute the key")

		assert.NotEqual(t, ComputeReplayKey(secret, "whd-1"), ComputeReplayKey([]byte("other"), "whd-1"))
		assert.NotEqual(t, ComputeIdempotencyKey(secret, "whd-1", 1), ComputeIdempotencyKey([]byte("other"), "whd-1", 1))
		assert.NotContains(t, ComputeReplayKey(secret, "whd-1"), "whd-1", "the delivery id is not exposed")
	})

	t.Run("CRY-032 with no secret the plain form is an explicit, named choice", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, ComputeReplayKeyUnsigned("whd-1"), ComputeReplayKey(nil, "whd-1"))
		assert.Equal(t, ComputeReplayKeyUnsigned("whd-1"), ComputeReplayKey([]byte{}, "whd-1"))
		assert.Equal(t, "rk_whd-1", ComputeReplayKeyUnsigned("whd-1"), "the unsigned form is not HMAC-bound")
		assert.Equal(t, "whd-1:3", ComputeIdempotencyKey(nil, "whd-1", 3))
	})

	t.Run("CRY-033 an empty id or an attempt below 1 returns the empty key", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, ComputeReplayKey(secret, ""))
		assert.Empty(t, ComputeReplayKey(nil, ""))
		assert.Empty(t, ComputeReplayKeyUnsigned(""))
		assert.Empty(t, ComputeIdempotencyKey(secret, "", 1))
		assert.Empty(t, ComputeIdempotencyKey(secret, "whd-1", 0))
		assert.Empty(t, ComputeIdempotencyKey(secret, "whd-1", -1))
		assert.Empty(t, ComputeIdempotencyKey(nil, "", 1))
	})
}
