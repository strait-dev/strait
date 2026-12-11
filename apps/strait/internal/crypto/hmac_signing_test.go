package crypto

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSignWebhookRequest_GoldenHeaders(t *testing.T) {
	t.Parallel()

	secret := []byte("test-secret")
	body := []byte(`{"event":"api_key.auto_rotated"}`)
	deliveryID := "01HXYZ0123456789ABCDEFGHJK"
	timestamp := "2026-05-11T12:00:00Z"

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.com/hook", nil)
	require.NoError(t, SignWebhookRequest(req, secret, body, deliveryID, timestamp))

	// X-Strait-Signature is v1=<hex> over timestamp + "." + body, matching every
	// other Strait signing path (delivery id is a header, not part of the HMAC).
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	wantSig := hex.EncodeToString(mac.Sum(nil))

	// The sha256= header is a body-only HMAC (GitHub convention).
	bodyMac := hmac.New(sha256.New, secret)
	bodyMac.Write(body)
	wantBodySig := hex.EncodeToString(bodyMac.Sum(nil))

	assert.Equal(t, timestamp, req.Header.Get("X-Strait-Timestamp"))
	assert.Equal(t, deliveryID, req.Header.Get("X-Strait-Delivery-Id"))
	assert.Equal(t, "v1="+wantSig, req.Header.Get("X-Strait-Signature"))
	assert.Equal(t, "sha256="+wantBodySig, req.Header.Get("X-Strait-Signature-256"))
	assert.NotEqual(t, wantSig, wantBodySig, "timestamped and body-only signatures must differ")
}

func TestSignWebhookRequest_NoSecretIsTypedError(t *testing.T) {
	t.Parallel()

	t.Run("CRY-005 an empty secret returns ErrMissingSecret and sets no header", func(t *testing.T) {
		t.Parallel()
		for name, secret := range map[string][]byte{"nil": nil, "empty": {}} {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.com/hook", nil)
			err := SignWebhookRequest(req, secret, []byte("body"), "id", "ts")
			require.ErrorIs(t, err, ErrMissingSecret, name)
			for _, h := range []string{"X-Strait-Timestamp", "X-Strait-Delivery-ID", "X-Strait-Signature", "X-Strait-Signature-256"} {
				assert.Empty(t, req.Header.Get(h), "%s: header %s", name, h)
			}
		}
	})

	t.Run("CRY-006 a nil request returns ErrNilRequest and does not panic", func(t *testing.T) {
		t.Parallel()
		require.ErrorIs(t, SignWebhookRequest(nil, []byte("s"), []byte("b"), "id", "ts"), ErrNilRequest)
	})
}

func TestSignWebhookRequest_SignatureHeaderFormat(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.com/hook", nil)
	require.NoError(t, SignWebhookRequest(req, []byte("s"), []byte("b"), "deliv", "2026-01-01T00:00:00Z"))

	// Regression guard for signing consistency: X-Strait-Signature is the same
	// v1=<hex> single-token format used by every other Strait signing path, not a
	// compound t=,d=,v1= value.
	sig := req.Header.Get("X-Strait-Signature")
	require.True(t, strings.HasPrefix(sig, "v1="))
	require.NotContains(t, sig, ",", "signature must be a single v1= token")
	require.NotContains(t, sig, "t=")
}

func TestWebhookSignatureHeaderHelpers_CRY003(t *testing.T) {
	t.Parallel()

	var sigHex hmacSignatureHex
	copy(sigHex[:], strings.Repeat("a", len(sigHex)))

	assert.Equal(t, "v1="+strings.Repeat("a", len(sigHex)), webhookV1SignatureHeader(sigHex))
	assert.Equal(t, "sha256="+strings.Repeat("a", len(sigHex)), webhookSHA256SignatureHeader(sigHex))
}

func TestSignWebhookRequest_ReplacesExistingHeaderValues_CRY004_SDK064(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.com/hook", nil)
	req.Header[headerStraitTimestamp] = []string{"old", "duplicate"}
	req.Header[headerStraitDeliveryID] = []string{"old", "duplicate"}
	req.Header[headerStraitSignature] = []string{"old", "duplicate"}
	req.Header[headerStraitSignature256] = []string{"old", "duplicate"}

	require.NoError(t, SignWebhookRequest(req, []byte("s"), []byte("b"), "deliv", "2026-01-01T00:00:00Z"))

	assert.Equal(t, []string{"2026-01-01T00:00:00Z"}, req.Header.Values(headerStraitTimestamp))
	assert.Equal(t, []string{"deliv"}, req.Header.Values(headerStraitDeliveryID))
	assert.Len(t, req.Header.Values(headerStraitSignature), 1)
	assert.Len(t, req.Header.Values(headerStraitSignature256), 1)
}

func BenchmarkSignWebhookRequest(b *testing.B) {
	req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "https://example.com/hook", nil)
	secret := []byte("test-secret")
	body := []byte(`{"event":"api_key.auto_rotated","id":"01HXYZ0123456789ABCDEFGHJK"}`)
	deliveryID := "01HXYZ0123456789ABCDEFGHJK"
	timestamp := "2026-05-11T12:00:00Z"

	b.ReportAllocs()
	for b.Loop() {
		if err := SignWebhookRequest(req, secret, body, deliveryID, timestamp); err != nil {
			b.Fatal(err)
		}
		if req.Header.Get("X-Strait-Signature-256") == "" {
			b.Fatal("missing signature header")
		}
	}
}
