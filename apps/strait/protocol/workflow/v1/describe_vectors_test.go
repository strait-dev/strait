package v1_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
)

// CLI-041: the describe cases of signatures.json follow the rules of the README: the signature is checked first, over
// ts.run_id.body as for any call; then a describe call needs a dsc_ run id and no other call may have one; then the
// body of a describe call is {"type":"describe"}.
func TestCLI041_DescribeVectorsKeepTheRules(t *testing.T) {
	t.Parallel()
	var file struct {
		Body  string
		Cases []struct {
			Name    string
			Now     int64
			Secrets []struct{ Secret string }
			Headers map[string]string
			Body    *string
			Want    string
		} `json:"describe_cases"`
	}
	load(t, "testdata/vectors/signatures.json", &file)
	require.NotEmpty(t, file.Cases)
	wants := map[string]bool{}
	for _, c := range file.Cases {
		body := file.Body
		if c.Body != nil {
			body = *c.Body
		}
		secrets := make([]string, len(c.Secrets))
		for i, s := range c.Secrets {
			secrets[i] = s.Secret
		}
		got := signatureOf(secrets, c.Headers, []byte(body), time.Unix(c.Now, 0))
		if got == "ok" {
			got = describeKind(c.Headers, body)
		}
		if got == "ok" {
			// A run call goes on through the checks of every call.
			got = checkCall(secrets, c.Headers, []byte(body), time.Unix(c.Now, 0))
		}
		assert.Equal(t, c.Want, got, c.Name)
		wants[c.Want] = true
	}
	assert.Equal(t, map[string]bool{"describe": true, "invalid_signature": true, "invalid_call": true}, wants)
}

// signatureOf is the first check of every call: a fresh signature of ts.run_id.body with one of the secrets.
func signatureOf(secrets []string, headers map[string]string, body []byte, now time.Time) string {
	for _, secret := range secrets {
		err := crypto.VerifyRequestSignature(crypto.SigningSecrets{Current: crypto.NewSecretString(secret)},
			headers["X-Strait-Timestamp"], headers["X-Run-Id"], body, headers["X-Strait-Signature"], now)
		if errors.Is(err, crypto.ErrStale) {
			return "stale_signature"
		}
		if err == nil {
			return "ok"
		}
	}
	return "invalid_signature"
}

// describeKind is what serve() answers a call whose signature passed, as far as the kind of the call goes.
func describeKind(headers map[string]string, body string) string {
	describe := strings.EqualFold(strings.TrimSpace(headers["X-Strait-Call"]), "describe")
	if describe != strings.HasPrefix(headers["X-Run-Id"], "dsc_") {
		return "invalid_call"
	}
	if !describe {
		return "ok"
	}
	if body != `{"type":"describe"}` {
		return "invalid_call"
	}
	return "describe"
}

// The describe signature is the one internal/crypto makes, so Strait's describe call verifies at a client.
func TestCLI041_DescribeSignatureIsTheSigningOfACall(t *testing.T) {
	t.Parallel()
	var file struct {
		Cases []struct {
			Secrets []struct{ Secret string }
			Headers map[string]string
			Body    *string
			Want    string
		} `json:"describe_cases"`
	}
	load(t, "testdata/vectors/signatures.json", &file)
	good := file.Cases[0]
	require.Equal(t, "describe", good.Want)
	require.NotNil(t, good.Body)
	assert.Equal(t, good.Headers["X-Strait-Signature"], crypto.SignRequest([]byte(good.Secrets[0].Secret),
		good.Headers["X-Strait-Timestamp"], good.Headers["X-Run-Id"], []byte(*good.Body)))
}
