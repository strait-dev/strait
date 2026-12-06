package crypto

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// signingVectorsPath is the one vectors file the server and the SDKs share.
const signingVectorsPath = "../../testdata/signing-vectors.json"

type signingVector struct {
	Name            string `json:"name"`
	Secret          string `json:"secret"`
	Timestamp       string `json:"timestamp"`
	Body            string `json:"body"`
	SignatureV1     string `json:"signature_v1"`
	SignatureSHA256 string `json:"signature_sha256"`
}

type rejectedVector struct {
	signingVector
	Now   int64  `json:"now"`
	Error string `json:"error"`
}

type signingVectorFile struct {
	ToleranceSeconds int              `json:"tolerance_seconds"`
	Vectors          []signingVector  `json:"vectors"`
	Rejected         []rejectedVector `json:"rejected"`
}

func loadSigningVectors(t *testing.T) signingVectorFile {
	t.Helper()
	raw, err := os.ReadFile(signingVectorsPath)
	require.NoError(t, err)
	var file signingVectorFile
	require.NoError(t, json.Unmarshal(raw, &file))
	require.NotEmpty(t, file.Vectors)
	require.NotEmpty(t, file.Rejected)
	return file
}

func isASCII(s string) bool {
	for i := range len(s) {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// TestSigningGoldenVectors pins the signer and the verifier to the published vectors. The vectors
// were produced by an independent HMAC implementation, and the SDK verifier tests read the same
// file, so a change to the signing scheme fails here before it can drift from the SDK.
func TestSigningGoldenVectors(t *testing.T) {
	t.Parallel()
	file := loadSigningVectors(t)

	for _, v := range file.Vectors {
		t.Run("SDK-065 CRY-010 the server signer matches the published vector for "+v.Name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequest(http.MethodPost, "https://example.com/hook", nil)

			require.NoError(t, SignWebhookRequest(req, []byte(v.Secret), []byte(v.Body), "delivery-1", v.Timestamp))

			assert.Equal(t, v.SignatureV1, req.Header.Get("X-Strait-Signature"))
			assert.Equal(t, v.SignatureSHA256, req.Header.Get("X-Strait-Signature-256"))
			assert.Equal(t, v.Timestamp, req.Header.Get("X-Strait-Timestamp"))
		})

		t.Run("CRY-010 the server verifier accepts the published vector for "+v.Name, func(t *testing.T) {
			t.Parallel()
			signedAt, err := strconv.ParseInt(v.Timestamp, 10, 64)
			require.NoError(t, err)

			err = VerifyWebhookSignature(SigningSecrets{Current: NewSecretString(v.Secret)},
				v.Timestamp, []byte(v.Body), v.SignatureV1, time.Unix(signedAt, 0))

			assert.NoError(t, err)
		})
	}

	t.Run("CRY-010 the file names the tolerance the server applies", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, WebhookTimestampTolerance, time.Duration(file.ToleranceSeconds)*time.Second)
	})

	t.Run("CRY-009 non-ascii secrets and bodies are signed as their utf-8 bytes", func(t *testing.T) {
		t.Parallel()
		var secrets, bodies int
		for _, v := range file.Vectors {
			if isASCII(v.Secret) && isASCII(v.Body) {
				continue
			}
			if !isASCII(v.Secret) {
				secrets++
			}
			if !isASCII(v.Body) {
				bodies++
			}
			req := httptest.NewRequest(http.MethodPost, "https://example.com/hook", nil)
			require.NoError(t, SignWebhookRequest(req, []byte(v.Secret), []byte(v.Body), "delivery-1", v.Timestamp))
			assert.Equal(t, v.SignatureV1, req.Header.Get("X-Strait-Signature"), v.Name)
		}
		assert.Positive(t, secrets, "the file must hold a non-ascii secret")
		assert.Positive(t, bodies, "the file must hold a non-ascii body")
	})
}

func TestSigningRejectedVectors(t *testing.T) {
	t.Parallel()
	errorsByName := map[string]error{
		"bad_signature":    ErrBadSignature,
		"stale":            ErrStale,
		"malformed_header": ErrMalformedHeader,
		"missing_header":   ErrMissingHeader,
		"missing_secret":   ErrMissingSecret,
	}

	for _, v := range loadSigningVectors(t).Rejected {
		t.Run("CRY-010 the server verifier refuses the published vector for "+v.Name, func(t *testing.T) {
			t.Parallel()
			want, known := errorsByName[v.Error]
			require.True(t, known, "unknown error name %q", v.Error)

			err := VerifyWebhookSignature(SigningSecrets{Current: NewSecretString(v.Secret)},
				v.Timestamp, []byte(v.Body), v.SignatureV1, time.Unix(v.Now, 0))

			assert.ErrorIs(t, err, want)
		})
	}
}
