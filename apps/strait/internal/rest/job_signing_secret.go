package rest

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
)

func newEndpointSigningSecret() (string, error) {
	random := make([]byte, 32)
	if _, err := rand.Read(random); err != nil {
		return "", fmt.Errorf("generate endpoint signing secret: %w", err)
	}
	return "esec_" + hex.EncodeToString(random), nil
}

// ensureEndpointSigningSecret returns sealed, or a new sealed secret when there
// is none, so a job can be called as soon as it exists. Without an encryption
// key no secret can be stored, and calls to the job's endpoint are refused.
func (s *Server) ensureEndpointSigningSecret(sealed string) (string, error) {
	if sealed != "" {
		return sealed, nil
	}
	if s.encryptor == nil {
		slog.Warn("job has no endpoint signing secret and none can be stored without an encryption key")
		return "", nil
	}
	secret, err := newEndpointSigningSecret()
	if err != nil {
		return "", err
	}
	return s.encryptEndpointSigningSecret(secret)
}
