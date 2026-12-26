package triggers

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/webhook"
)

func TestReplayKey_TRIG061_NamesTheSignatureAndNotItsHeader(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-061 a claim keeps the form that earlier servers stored", func(t *testing.T) {
		t.Parallel()
		sum := sha256.Sum256([]byte("event-source-signature:src-1:hmac-sha256:sha256=abcdef"))
		assert.Equal(t, "event-source-signature:"+hex.EncodeToString(sum[:]),
			replayKey(&domain.EventSource{ID: "src-1", SignatureAlgorithm: algorithmHMACSHA256}, "sha256=abcdef"))
	})

	t.Run("TRIG-061 reordered and unknown parts of a stripe header do not make a new signature", func(t *testing.T) {
		t.Parallel()
		const secret, payload = "whsec_canonical", `{"event":"deploy"}`
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(ts + "." + payload))
		signature := hex.EncodeToString(mac.Sum(nil))

		source := &domain.EventSource{ID: "src-1", SignatureAlgorithm: algorithmStripeV1, SignatureHeader: "Stripe-Signature", SignatureSecretEnc: []byte(secret)}
		signatures := Signatures{Decrypt: func(b []byte) ([]byte, error) { return b, nil }, Validate: webhook.ValidateSignatureForReplay}
		key := func(header string) string {
			got, err := signatures.verify(source, []byte(payload), func(string) string { return header })
			require.NoError(t, err)
			require.NotEmpty(t, got)
			return got
		}
		assert.Equal(t, key("t="+ts+",v1="+signature), key("v1=deadbeef,v1="+signature+",x=ignored,t="+ts))
	})

	t.Run("TRIG-061 a claim outlives the time a signature is accepted", func(t *testing.T) {
		t.Parallel()
		assert.GreaterOrEqual(t, replayWindow(algorithmStripeV1), 2*5*time.Minute)
		assert.Equal(t, DedupeWindow, replayWindow(algorithmHMACSHA256))
		assert.Equal(t, DedupeWindow, replayWindow(algorithmGitHubSHA256))
	})
}
