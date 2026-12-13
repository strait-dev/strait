package crypto

import (
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// signForTest signs body at ts and returns the v1 header the verifier expects.
func signForTest(secret []byte, ts int64, body []byte) (tsText, header string) {
	tsText = strconv.FormatInt(ts, 10)
	return tsText, testV1Header(secret, tsText, body)
}

func FuzzSignThenVerify(f *testing.F) {
	f.Add([]byte("secret"), []byte(`{"a":1}`), int64(1_800_000_000))
	f.Add([]byte("s"), []byte{}, int64(0))
	f.Add([]byte("\x00\xff"), []byte("\x00\x01\x02"), int64(-5))

	f.Fuzz(func(t *testing.T, secret, body []byte, ts int64) {
		if len(secret) == 0 {
			t.Skip("an empty secret never verifies (CRY-020)")
		}
		now := time.Unix(ts, 0)
		tsText, header := signForTest(secret, ts, body)
		s := SigningSecrets{Current: NewSecret(secret)}
		if err := VerifyWebhookSignature(s, tsText, body, header, now); err != nil {
			t.Fatalf("verify(sign(x)) failed: %v", err)
		}
		// Any change to the body or the secret must fail.
		if len(body) > 0 {
			flipped := append([]byte(nil), body...)
			flipped[0] ^= 0x01
			if err := VerifyWebhookSignature(s, tsText, flipped, header, now); err == nil {
				t.Fatal("a changed body verified")
			}
		}
		other := append(append([]byte(nil), secret...), 'x')
		if err := VerifyWebhookSignature(SigningSecrets{Current: NewSecret(other)}, tsText, body, header, now); err == nil {
			t.Fatal("a changed secret verified")
		}
	})
}

func TestSignVerifyProperty(t *testing.T) {
	t.Parallel()

	t.Run("CRY-019 verify(sign(x)) passes and each one-bit change fails for 10000 random inputs", func(t *testing.T) {
		t.Parallel()
		rng := rand.New(rand.NewPCG(7, 11))
		randBytes := func(n int) []byte {
			b := make([]byte, n)
			for i := range b {
				b[i] = byte(rng.UintN(256))
			}
			return b
		}
		for i := range 10_000 {
			secret := randBytes(1 + rng.IntN(48))
			body := randBytes(rng.IntN(256))
			ts := int64(1_700_000_000 + rng.IntN(100_000_000))
			now := time.Unix(ts, 0)
			tsText, header := signForTest(secret, ts, body)
			s := SigningSecrets{Current: NewSecret(secret)}

			require.NoError(t, VerifyWebhookSignature(s, tsText, body, header, now), "iteration %d", i)

			if len(body) > 0 {
				flipped := append([]byte(nil), body...)
				flipped[rng.IntN(len(flipped))] ^= 1 << rng.UintN(8)
				require.ErrorIs(t, VerifyWebhookSignature(s, tsText, flipped, header, now), ErrBadSignature, "body bit, iteration %d", i)
			}
			flippedSecret := append([]byte(nil), secret...)
			flippedSecret[rng.IntN(len(flippedSecret))] ^= 1 << rng.UintN(8)
			require.ErrorIs(t, VerifyWebhookSignature(SigningSecrets{Current: NewSecret(flippedSecret)}, tsText, body, header, now), ErrBadSignature, "secret bit, iteration %d", i)

			otherTS := strconv.FormatInt(ts+1, 10)
			require.ErrorIs(t, VerifyWebhookSignature(s, otherTS, body, header, now), ErrBadSignature, "timestamp, iteration %d", i)
		}
	})
}
