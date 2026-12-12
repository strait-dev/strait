package crypto

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const redactionCanary = "canary-secret-8d1f0c6a2b9e4f37a5c1d0e2"

// leakForms are the shapes a secret could take if printed without care.
func leakForms(secret string) []string {
	return []string{
		secret,
		hex.EncodeToString([]byte(secret)),
		base64.StdEncoding.EncodeToString([]byte(secret)),
		fmt.Sprintf("%d", []byte(secret)),
	}
}

func assertNoLeak(t *testing.T, output string, secrets ...string) {
	t.Helper()
	for _, secret := range secrets {
		for _, form := range leakForms(secret) {
			assert.NotContains(t, output, form)
		}
	}
}

func TestSecretRedaction(t *testing.T) {
	t.Parallel()
	secret := NewSecretString(redactionCanary)
	type holder struct {
		Exported Secret `json:"exported"`
		hidden   Secret
	}
	held := holder{Exported: secret, hidden: secret}

	t.Run("CRY-035 every format verb prints the placeholder", func(t *testing.T) {
		t.Parallel()
		// fmt calls no method on what it reaches through an unexported field,
		// whatever the shape of the container.
		containers := struct {
			slice  []Secret
			array  [1]Secret
			byName map[string]Secret
			nested []holder
		}{
			slice: []Secret{secret}, array: [1]Secret{secret},
			byName: map[string]Secret{"k": secret}, nested: []holder{held},
		}
		for _, verb := range []string{"%s", "%v", "%+v", "%#v", "%q", "%x", "%X", "%d", "%c", "%U", "%e", "%t", "%p"} {
			if verb != "%p" {
				assert.Equal(t, "[redacted]", fmt.Sprintf(verb, secret), verb)
				assert.Equal(t, "[redacted]", fmt.Sprintf(verb, &secret), verb)
			}
			for _, value := range []any{secret, held, &held, containers, &containers} {
				assertNoLeak(t, fmt.Sprintf(verb, value), redactionCanary)
			}
		}
		assert.Equal(t, "[redacted]", secret.String())
	})

	t.Run("CRY-035 JSON and slog print the placeholder", func(t *testing.T) {
		t.Parallel()
		encoded, err := json.Marshal(held)
		require.NoError(t, err)
		assert.JSONEq(t, `{"exported":"[redacted]"}`, string(encoded))

		var logged bytes.Buffer
		for _, logger := range []*slog.Logger{
			slog.New(slog.NewJSONHandler(&logged, nil)),
			slog.New(slog.NewTextHandler(&logged, nil)),
		} {
			logger.Info("secret", "value", secret, "held", held, "signing", SigningSecrets{Current: secret, Previous: secret})
		}
		assert.Contains(t, logged.String(), "[redacted]")
		assertNoLeak(t, logged.String(), redactionCanary)
	})

	t.Run("CRY-035 key holders print nothing about their keys", func(t *testing.T) {
		t.Parallel()
		key := NewSecretString("0123456789abcdef0123456789abcdef")
		local, err := NewLocalKeyProvider(key)
		require.NoError(t, err)
		encryptor, err := NewEncryptor("0123456789abcdef0123456789abcdef")
		require.NoError(t, err)
		rotator, err := NewKeyRotatorFromStrings("0123456789abcdef0123456789abcdef")
		require.NoError(t, err)

		var logged bytes.Buffer
		slog.New(slog.NewJSONHandler(&logged, nil)).Info("keys", "local", local, "encryptor", encryptor, "rotator", rotator)
		for _, holder := range []any{local, *local, encryptor, rotator} {
			fmt.Fprintf(&logged, "%v %+v %#v", holder, holder, holder)
		}
		assertNoLeak(t, logged.String(), "0123456789abcdef0123456789abcdef")
		assert.Equal(t, "[redacted]", fmt.Sprintf("%+v", encryptor))
		assert.Equal(t, "[redacted]", fmt.Sprintf("%+v", rotator))
	})

	t.Run("CRY-035 Destroy overwrites every copy", func(t *testing.T) {
		t.Parallel()
		first := NewSecretString(redactionCanary)
		second := first

		first.Destroy()

		assert.Equal(t, make([]byte, len(redactionCanary)), second.Reveal())
	})
}

func TestSignatureErrorsCarryNoSecret(t *testing.T) {
	t.Parallel()

	t.Run("CRY-035 no signing or verification error names the secret or the signed input", func(t *testing.T) {
		t.Parallel()
		now := time.Unix(1_800_000_000, 0)
		ts := testUnix(now)
		body := []byte(`{"card":"canary-body-4111111111111111"}`)
		secrets := SigningSecrets{Current: NewSecretString(redactionCanary)}
		good := testV1Header([]byte(redactionCanary), ts, body)
		forged := testV1Header([]byte("not the secret"), ts, body)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.com/hook", nil)

		failures := []error{
			VerifyWebhookSignature(secrets, ts, body, forged, now),
			VerifyWebhookSignature(secrets, ts, body, "v1="+redactionCanary, now),
			VerifyWebhookSignature(secrets, redactionCanary, body, good, now),
			VerifyWebhookSignature(secrets, ts, body, good, now.Add(time.Hour)),
			VerifyWebhookSignature(secrets, ts, body, "", now),
			VerifyWebhookSignature(SigningSecrets{}, ts, body, good, now),
			SignWebhookRequest(nil, []byte(redactionCanary), body, "id", ts),
			SignWebhookRequest(req, nil, body, "id", ts),
		}
		for _, err := range failures {
			require.Error(t, err)
			assertNoLeak(t, fmt.Sprintf("%v %+v", err, err), redactionCanary, string(body), good[3:])
		}
	})

	t.Run("CRY-035 no key length error names the key", func(t *testing.T) {
		t.Parallel()
		short := "canary-short-key"
		_, encryptorErr := NewEncryptor(short)
		_, localErr := NewLocalKeyProvider(NewSecretString(short))
		for _, err := range []error{encryptorErr, localErr} {
			require.Error(t, err)
			assertNoLeak(t, err.Error(), short)
		}
	})
}
