package worker

import (
	"encoding/json"
	"os"
	"testing"

	"strait/internal/dispatch"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSignHTTPDispatchGoldenVectors checks the dispatch signer against the same published
// vectors the crypto package and the SDK verifier use, so every Strait signing path agrees.
func TestSignHTTPDispatchGoldenVectors(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../testdata/signing-vectors.json")
	require.NoError(t, err)
	var file struct {
		Vectors []struct {
			Name        string `json:"name"`
			Secret      string `json:"secret"`
			Timestamp   string `json:"timestamp"`
			Body        string `json:"body"`
			SignatureV1 string `json:"signature_v1"`
		} `json:"vectors"`
	}
	require.NoError(t, json.Unmarshal(raw, &file))
	require.NotEmpty(t, file.Vectors)

	for _, v := range file.Vectors {
		t.Run("SDK-065 the dispatch signer matches the published vector for "+v.Name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, v.SignatureV1, dispatch.SignHTTPDispatch(v.Secret, v.Timestamp, []byte(v.Body)))
		})
	}
}
