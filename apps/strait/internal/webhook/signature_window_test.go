package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func trigStripeHeader(secret string, signedAt time.Time, body []byte) string {
	ts := strconv.FormatInt(signedAt.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts))
	mac.Write([]byte("."))
	mac.Write(body)
	return "t=" + ts + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}

func TestTRIG061_SignatureTimestampWindow(t *testing.T) {
	t.Parallel()

	const secret = "whsec_window"
	body := []byte(`{"event":"deploy"}`)
	now := time.Date(2026, time.June, 1, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name     string
		offset   time.Duration
		wantFail bool
	}{
		{name: "just inside the window, past", offset: -299 * time.Second},
		{name: "exactly at the window edge, past", offset: -300 * time.Second},
		{name: "one second past the window edge", offset: -301 * time.Second, wantFail: true},
		{name: "just inside the window, future", offset: 299 * time.Second},
		{name: "exactly at the window edge, future", offset: 300 * time.Second},
		{name: "one second past the window edge, future", offset: 301 * time.Second, wantFail: true},
		{name: "a day old", offset: -24 * time.Hour, wantFail: true},
		{name: "a day ahead", offset: 24 * time.Hour, wantFail: true},
	}
	for _, tc := range cases {
		t.Run("TRIG-061 "+tc.name, func(t *testing.T) {
			t.Parallel()
			header := trigStripeHeader(secret, now.Add(tc.offset), body)
			err := validateStripeV1At(now, secret, body, header)
			if tc.wantFail {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
		})
	}

	t.Run("TRIG-061 a stale timestamp is rejected even when the signature is valid", func(t *testing.T) {
		t.Parallel()
		header := trigStripeHeader(secret, now.Add(-time.Hour), body)
		err := validateStripeV1At(now, secret, body, header)
		assert.ErrorContains(t, err, "too old")
	})

	t.Run("TRIG-061 the public entry point uses the wall clock", func(t *testing.T) {
		t.Parallel()
		fresh := trigStripeHeader(secret, time.Now(), body)
		require.NoError(t, ValidateSignature("stripe-v1", secret, body, fresh))
		stale := trigStripeHeader(secret, time.Now().Add(-10*time.Minute), body)
		assert.Error(t, ValidateSignature("stripe-v1", secret, body, stale))
	})
}
