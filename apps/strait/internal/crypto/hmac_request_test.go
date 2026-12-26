package crypto

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSignRequest(t *testing.T) {
	t.Parallel()
	body := []byte(`{"hello":"world"}`)
	got := SignRequest([]byte("secret"), "123", "run-1", body)

	assert.True(t, strings.HasPrefix(got, "v1="))
	assert.Equal(t, got, SignRequest([]byte("secret"), "123", "run-1", body))
	assert.NotEqual(t, got, SignRequest([]byte("other"), "123", "run-1", body))
	assert.NotEqual(t, got, SignRequest([]byte("secret"), "124", "run-1", body))
	assert.NotEqual(t, got, SignRequest([]byte("secret"), "123", "run-2", body))
	assert.NotEqual(t, got, SignRequest([]byte("secret"), "123", "", body))
	assert.NotEqual(t, got, SignRequest([]byte("secret"), "123", "run-1", []byte("other")))
	assert.Empty(t, SignRequest(nil, "123", "run-1", body), "no key, no signature")
}

func FuzzSignRequest_PROTO041(f *testing.F) {
	f.Add("secret", "1234567890", "run-1", []byte(`{"hello":"world"}`))
	f.Add("", "", "", []byte(nil))
	f.Add("sec\x00ret", "ts\nnewline", "run.with.dots", []byte("\x00\x01\x02"))

	f.Fuzz(func(t *testing.T, secret, timestamp, runID string, body []byte) {
		sig := SignRequest([]byte(secret), timestamp, runID, body)
		if secret == "" {
			assert.Empty(t, sig)
			return
		}
		assert.True(t, strings.HasPrefix(sig, "v1="))
	})
}

func BenchmarkSignRequest(b *testing.B) {
	body := []byte(`{"event":"run.completed","status":"completed"}`)
	secret := []byte("endpoint-signing-secret")

	b.ReportAllocs()
	for b.Loop() {
		if SignRequest(secret, "1780839000", "run-1", body) == "" {
			b.Fatal("SignRequest() returned an empty signature")
		}
	}
}
