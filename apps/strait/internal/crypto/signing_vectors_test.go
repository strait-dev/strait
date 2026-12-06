package crypto

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type signingVector struct {
	Name            string `json:"name"`
	Secret          string `json:"secret"`
	Timestamp       string `json:"timestamp"`
	Body            string `json:"body"`
	SignatureV1     string `json:"signature_v1"`
	SignatureSHA256 string `json:"signature_sha256"`
}

func loadSigningVectors(t *testing.T) []signingVector {
	t.Helper()
	raw, err := os.ReadFile("testdata/signing_vectors.json")
	require.NoError(t, err)
	var file struct {
		Vectors []signingVector `json:"vectors"`
	}
	require.NoError(t, json.Unmarshal(raw, &file))
	require.NotEmpty(t, file.Vectors)
	return file.Vectors
}

// TestSigningGoldenVectors pins the signer to the published vectors in testdata. The vectors
// were produced by an independent HMAC implementation, and the SDK verifier tests read the same
// file, so a change to the signing scheme fails here before it can drift from the SDK.
func TestSigningGoldenVectors(t *testing.T) {
	t.Parallel()

	for _, v := range loadSigningVectors(t) {
		t.Run("SDK-065 the server signer matches the published vector for "+v.Name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequest(http.MethodPost, "https://example.com/hook", nil)

			require.NoError(t, SignWebhookRequest(req, []byte(v.Secret), []byte(v.Body), "delivery-1", v.Timestamp))

			assert.Equal(t, v.SignatureV1, req.Header.Get("X-Strait-Signature"))
			assert.Equal(t, v.SignatureSHA256, req.Header.Get("X-Strait-Signature-256"))
			assert.Equal(t, v.Timestamp, req.Header.Get("X-Strait-Timestamp"))
		})
	}
}
